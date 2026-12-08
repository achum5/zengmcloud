import { useState } from "react";
import { useLevelSide } from "../../components/Controller/LevelSwitch.tsx";
import {
	collegeClassLabel,
	draftPct,
	collegeYear,
	isSchoolTid,
} from "../../../common/college.ts";
import { Dropdown } from "react-bootstrap";
import { dropdownOptions } from "../../hooks/useDropdownOptions.tsx";
import { arrayMove } from "@dnd-kit/sortable";
import { PLAYER, WEBSITE_ROOT } from "../../../common/constants.ts";
import { DataTable } from "../../components/DataTable/index.tsx";
import { MoreLinks } from "../../components/MoreLinks.tsx";
import { SocialEmbed } from "../../components/SocialEmbed.tsx";
import useTitleBar from "../../hooks/useTitleBar.tsx";
import { helpers } from "../../util/helpers.ts";
import { showNotification } from "../../util/showNotification.ts";
import { toWorker } from "../../util/toWorker.ts";
import { getCols } from "../../../common/getCols.ts";
import { useLocal } from "../../util/local.ts";
import PlayingTime, { ptModifiers } from "./PlayingTime.tsx";
import TopStuff from "./TopStuff.tsx";
import { TeamHub } from "./TeamHub.tsx";
import DepthChart from "./DepthChart.tsx";
import type { Phase, View } from "../../../common/types.ts";
import { wrappedContract } from "../../components/contract.tsx";
import type {
	DataTableRow,
	SortBy,
} from "../../components/DataTable/index.tsx";
import {
	PlayerNameLabels,
	wrappedPlayerNameLabels,
} from "../../components/PlayerNameLabels.tsx";
import { SeasonNoteButton } from "../../components/SeasonNoteButton.tsx";
import { seasonNoteSectionsFor } from "../../../common/seasonNote.ts";
import { buildPlayerNoteLinks } from "../../util/linkifyRecap.ts";
import { wrappedMood } from "../../components/Mood.tsx";
import {
	ratingWithChangeCol,
	wrappedRatingWithChange,
} from "../../components/RatingWithChange.tsx";
import type { BulkAction } from "../../components/DataTable/BulkActions.tsx";
import { groupByUnique } from "../../../common/utils.ts";
import { CountryFlag } from "../../components/CountryFlag.tsx";
import { wrappedSafeHtml } from "../../components/SafeHtml.tsx";
import { HelpPopover } from "../../components/HelpPopover.tsx";
import { showUndoNotification } from "../../components/UndoNotification.tsx";
import { confirm } from "../../util/confirm.tsx";
import { bySport } from "../../../common/sportFunctions.ts";
import { AsyncButton } from "../../components/AsyncButton.tsx";
import { wrappedActionCell } from "../../components/wrappedActionCell.ts";

const handleRelease = async (
	p: View<"roster">["players"][number],
	phase: Phase,
	season: number,
	college: boolean,
) => {
	const justDrafted = helpers.justDrafted(p, phase, season);

	// What the release costs: shown when asking, and again with Undo after
	const contractNote = justDrafted ? (
		<span className="text-success">Non-guaranteed rookie contract</span>
	) : (
		<span className="text-danger">Owed money through {p.contract.exp}</span>
	);

	if (
		!(await confirm(
			<>
				Release {p.firstName} {p.lastName}?
				{college ? null : (
					<>
						<br />
						{contractNote}
					</>
				)}
			</>,
			{
				okText: "Release player",
			},
		))
	) {
		return;
	}

	const response = await toWorker("main", "releasePlayer", {
		pids: [p.pid],
	});
	if (typeof response === "string") {
		showNotification({
			type: "error",
			text: response,
		});
	} else if (typeof response === "number") {
		showUndoNotification({
			actionName: "release",
			undoKey: response,
			title: (
				<>
					Released {p.firstName} {p.lastName}
					<br />
					{contractNote}
				</>
			),
		});
	}
};

const Roster = ({
	collegeInfo,
	conf,
	editable,
	luxuryTaxAmount,
	maxRosterSize,
	minPayrollAmount,
	moreInfo,
	numPlayersOnCourt,
	payroll,
	players,
	playoffs,
	playoffsByConf,
	season,
	social,
	showSpectatorWarning,
	showRelease,
	showTradeFor,
	showTradingBlock,
	stats,
	t,
	teamOvr,
	tid,
	usePts,
}: View<"roster">) => {
	// (Links to the players of a country: on the college side, its own.)
	const collegeSide = useLevelSide() === "college";
	const [sortedPids, setSortedPids] = useState<number[] | undefined>(undefined);
	const [prevPlayers, setPrevPlayers] = useState(players);
	const {
		challengeNoRatings,
		college: collegeLeague,
		gender,
		phase,
		salaryCapType,
		season: currentSeason,
		showDepthChart,
		teamInfoCache,
		userTid,
		refreshedLook,
	} = useLocal([
		"refreshedLook",
		"challengeNoRatings",
		"college",
		"gender",
		"phase",
		"salaryCapType",
		"season",
		"showDepthChart",
		"teamInfoCache",
		"userTid",
	]);

	// A school on the college level: class years, no contracts or trades.
	const school = isSchoolTid(tid);
	const college = collegeLeague || school;

	useTitleBar({
		title: "Roster",
		dropdown: {
			fields: [
				{ key: "team", options: { type: "teams" }, value: tid },
				{ key: "season", options: { type: "seasons" }, value: season },
				// (College stat lines have the postseason in them.)
				...(school
					? []
					: [
							{
								key: "playoffs" as const,
								label: "Regular season or playoffs",
								options: dropdownOptions.playoffsCombined,
								value: playoffs,
							},
						]),
			],
			view: "roster",
		},
		moreInfoSeason: season,
		moreInfoTid: tid,
	});

	if (players !== prevPlayers) {
		setSortedPids(undefined);
		setPrevPlayers(players);
	}

	// Use the result of drag and drop to sort players, before the "official" order comes back as props
	let playersSorted: typeof players;
	if (sortedPids !== undefined) {
		const playersByPid = groupByUnique(players, "pid");
		playersSorted = sortedPids
			.map((pid) => playersByPid[pid])
			.filter((p) => p !== undefined);
	} else {
		playersSorted = players;
	}

	const profit = t.seasonAttrs !== undefined ? t.seasonAttrs.profit : 0;

	// College rosters: class years instead of years with team, NIL instead of
	// contracts, no trades, and a school's players' mood about coming back
	// (Alex, 2026-12-08: BBGM's, as pros' about re-signing).
	const showMood =
		season === currentSeason &&
		(!college || (school && players.some((p) => p.mood)));
	const showRelease2 = showRelease;
	const showTradeFor2 = showTradeFor && !college;
	const showTradingBlock2 = showTradingBlock && !college;

	// A school this season, till the transfer portal opens: each player's
	// chance to go pro and to be back next season (Alex, 2026-12-08).
	const showOdds =
		school &&
		season === currentSeason &&
		players.some((p) => p.draftOdds !== undefined);

	const cols = getCols(
		[
			"Name",
			"Pos",
			"Age",
			"Ovr",
			"Pot",
			// (A school's NIL: this season's only.)
			...(season === currentSeason || !school ? ["Contract"] : []),
			college ? "Class" : "stat:yearsWithTeam",
			...(showOdds ? ["Draft"] : []),
			"Country",
			...stats.map((stat) => `stat:${stat}`),
			...(editable ? ["PT"] : []),
			...(showMood ? ["Mood"] : []),
			...(showRelease2 ? ["Release"] : []),
			...(showTradeFor2 || showTradingBlock2 ? ["Trade"] : []),
			"Acquired",
		],
		{
			Country: {
				title: "",
				desc: "Country",
			},
			Draft: {
				title: "Draft",
				desc: "Chance he goes pro this year",
				sortSequence: ["desc", "asc"],
				sortType: "number",
			},
			...(college
				? { Contract: { title: "NIL", desc: "NIL deal this season" } }
				: {}),
			// Left aligned to match its neighbors Pos and Ovr
			Age: {
				align: "left",
			},
			Ovr: ratingWithChangeCol,
			Pot: ratingWithChangeCol,
			PT: {
				titleReact: (
					<>
						PT{" "}
						<HelpPopover title="Playing time modifier">
							<p>
								Your coach will divide up playing time based on ability and
								stamina. If you want to influence{" "}
								{helpers.pronoun(gender, "his")} judgement, your options are:
							</p>
							<table className="mb-3">
								{ptModifiers.map((info) => {
									return (
										<tr key={info.ptModifier} style={info.style}>
											<td className="px-1">{info.text}</td>
											<td className="px-1">{info.title}</td>
										</tr>
									);
								})}
							</table>
							<p className="text-danger">
								<b>Warning:</b> be careful increasing playing time! Players play
								worse when they are tired.
							</p>
						</HelpPopover>
					</>
				),
			},
			Mood: {
				titleReact: (
					<>
						Mood{" "}
						<HelpPopover title="Player mood">
							See{" "}
							<a
								href={`https://${WEBSITE_ROOT}/manual/player-mood/`}
								target="_blank"
							>
								the manual
							</a>{" "}
							for more info about player mood.
						</HelpPopover>
					</>
				),
			},
			Release: {
				titleReact: college ? (
					"Release"
				) : (
					<>
						Release{" "}
						<HelpPopover title="Release player">
							<p>
								To free up a roster spot, you can release a player from your
								team. You will still have to pay{" "}
								{helpers.pronoun(gender, "his")} salary (and have it count
								against the salary cap) until {helpers.pronoun(gender, "his")}{" "}
								contract expires (you can view your released players' contracts
								in your{" "}
								<a href={helpers.leagueUrl(["team_finances"])}>Team Finances</a>
								).
							</p>
							{salaryCapType === "soft" ? (
								<p>
									However, if you just drafted a player and the regular season
									has not started yet, {helpers.pronoun(gender, "his")} contract
									is not guaranteed and you can release{" "}
									{helpers.pronoun(gender, "him")} for free.
								</p>
							) : null}
						</HelpPopover>
					</>
				),
			},
		},
	);

	// Sort by pos for non-basketball sports
	const defaultSortCol = 1;

	// Team names only: a roster is one team in one season, so the writeups here
	// are read next to the row they are about rather than as a career.
	const noteLinksBySeason = buildPlayerNoteLinks(teamInfoCache);

	const rows: DataTableRow<"player">[] = playersSorted.map((p, i) => {
		const showRatings = !challengeNoRatings || p.tid === PLAYER.RETIRED;
		const nextPlayer = playersSorted[i + 1];

		// His writeup for the season this roster is showing, opened from his name
		// - the same piece his own page hangs off that season's stats row.
		const seasonNote = seasonNoteSectionsFor(p.note, season);
		const nameProps = {
			pid: p.pid,
			injury: p.injury,
			jerseyNumber: p.stats.jerseyNumber,
			season,
			skills: p.ratings.skills,
			defaultWatch: p.watch,
			firstName: p.firstName,
			firstNameShort: p.firstNameShort,
			lastName: p.lastName,
			awards: p.awards,
			neverShowCountry: true,
		};
		const nameCell = wrappedPlayerNameLabels({
			...nameProps,
			after:
				seasonNote.length > 0 ? (
					<SeasonNoteButton
						// The same face and line the row shows, so the writeup opens
						// under the player it is about rather than under his name in
						// plain text. Full names and no ratings popover: a modal header
						// has the room, and the popover would open a second modal on top
						// of this one.
						header={
							<div className="d-flex align-items-center gap-2">
								<PlayerNameLabels {...nameProps} fullNames hideRatingsPopover />
								<span className="text-body-secondary">{season}</span>
							</div>
						}
						id={`roster-note-${p.pid}`}
						linksFor={noteLinksBySeason}
						sections={seasonNote}
						title={`Read the ${season} writeup for ${p.firstName} ${p.lastName}`}
					/>
				) : null,
		});

		return {
			key: p.pid,
			metadata: {
				type: "player",
				pid: p.pid,
				season,
				playoffs,
			},
			classNames: ({ isDragged, isFiltered, sortBys }) => ({
				separator:
					!isDragged &&
					(!isFiltered || __SPORT !== "basketball") &&
					(sortBys === undefined ||
						(__SPORT !== "basketball" &&
							sortBys.length === 1 &&
							sortBys[0]![0] === defaultSortCol)) &&
					((__SPORT === "basketball" &&
						i === numPlayersOnCourt - 1 &&
						season === currentSeason) ||
						(__SPORT !== "basketball" &&
							nextPlayer !== undefined &&
							p.ratings.pos !== nextPlayer.ratings.pos)),
				"table-danger": p.hof,
				"table-info": p.tid === tid && season !== currentSeason,
			}),
			data: [
				nameCell,
				p.ratings.pos,
				p.age,
				showRatings
					? wrappedRatingWithChange(p.ratings.ovr, p.ratings.dovr)
					: null,
				showRatings
					? wrappedRatingWithChange(p.ratings.pot, p.ratings.dpot)
					: null,
				...(season === currentSeason || !school
					? [
							school
								? {
										value:
											p.nil === undefined
												? null
												: helpers.formatCurrency(p.nil / 1000, "M"),
										sortValue: p.nil ?? 0,
									}
								: p.contract.amount > 0
									? wrappedContract(p, { season })
									: null,
						]
					: []),
				college
					? {
							value: collegeClassLabel(p, season),
							sortValue: collegeYear(p, season) ?? 0,
						}
					: playoffs === "playoffs"
						? null
						: p.stats.yearsWithTeam,
				...(showOdds
					? [p.draftOdds].map((x) =>
							x === undefined
								? { value: null, sortValue: -1 }
								: {
										value: `${draftPct(x)}%`,
										sortValue: x,
										classNames: x === 0 ? "text-body-secondary" : undefined,
									},
						)
					: []),
				{
					value: (
						<>
							<a
								href={helpers.leagueUrl(
									// (On the college side, its players from there.)
									collegeSide
										? [
												"frivolities",
												"most",
												"country",
												window.encodeURIComponent(
													helpers.getCountry(p.born.loc),
												),
												"college",
											]
										: [
												"frivolities",
												"most",
												"country",
												window.encodeURIComponent(
													helpers.getCountry(p.born.loc),
												),
											],
								)}
							>
								<CountryFlag country={p.born.loc} />
							</a>
						</>
					),
					sortValue: p.born.loc,
					searchValue: p.born.loc,
				},
				...stats.map((stat) => helpers.roundStat(p.stats[stat], stat)),
				...(editable
					? [
							wrappedActionCell(
								<PlayingTime
									p={p}
									userTid={collegeInfo?.lineup ? tid : userTid}
								/>,
							),
						]
					: []),
				...(showMood
					? [
							school
								? wrappedMood({
										defaultType: "user",
										maxWidth: true,
										p,
										school: {
											abbrev: collegeInfo?.abbrev ?? t.region,
											signText: `return to ${t.region}`,
											mine: editable,
										},
									})
								: wrappedMood({
										defaultType: "current",
										maxWidth: true,
										p,
									}),
						]
					: []),
				...(showRelease2
					? [
							wrappedActionCell(
								<AsyncButton
									className="btn btn-light-bordered btn-xs"
									disabled={!p.canRelease}
									onClick={() =>
										handleRelease(p, phase, currentSeason, college)
									}
								>
									Release
								</AsyncButton>,
							),
						]
					: []),
				...(showTradeFor2
					? [
							wrappedActionCell(
								<button
									className="btn btn-light-bordered btn-xs"
									disabled={p.untradable}
									onClick={() => {
										toWorker("actions", "tradeFor", { pid: p.pid });
									}}
								>
									Trade for
								</button>,
							),
						]
					: []),
				...(showTradingBlock2
					? [
							// "Trade away", with a dropdown caret to toggle "Untouchable"
							// (protected from trade offers) for THIS team. Untouchable is
							// team-dependent: p.untouchableTid only counts while it equals the
							// current tid.
							(() => {
								const isUntouchable = p.untouchableTid === tid;
								return {
									value: (
										<Dropdown as="span" className="btn-group">
											<button
												className="btn btn-light-bordered btn-xs"
												disabled={p.untradable}
												title={isUntouchable ? "Marked untouchable" : undefined}
												onClick={() => {
													toWorker("actions", "addToTradingBlock", {
														pids: [p.pid],
													});
												}}
											>
												{isUntouchable ? (
													<span className="glyphicon glyphicon-lock me-1" />
												) : null}
												Trade away
											</button>
											<Dropdown.Toggle
												split
												id={`roster-untouchable-${p.pid}`}
												className="btn-light-bordered btn-xs"
												variant={"no-class" as any}
											/>
											<Dropdown.Menu>
												<Dropdown.Item
													onClick={() => {
														toWorker("main", "updatePlayerUntouchable", {
															pid: p.pid,
															untouchable: !isUntouchable,
														});
													}}
												>
													<span
														className="glyphicon glyphicon-lock me-2"
														style={{ opacity: isUntouchable ? 1 : 0.35 }}
													/>
													{isUntouchable
														? "Remove untouchable"
														: "Mark untouchable"}
												</Dropdown.Item>
											</Dropdown.Menu>
										</Dropdown>
									),
									searchValue: undefined,
									sortValue: undefined,
								};
							})(),
						]
					: []),
				wrappedSafeHtml(p.latestTransaction),
			],
		};
	});

	// (The record, payroll... alone in the team's banner, the refreshed look;
	// the rest of it over the roster.)
	const topStuffProps = {
		collegeInfo,
		conf,
		currentSeason,
		depthChart:
			__SPORT === "basketball" && showDepthChart ? (
				<DepthChart
					numPlayersOnCourt={numPlayersOnCourt}
					players={playersSorted}
					season={season}
					showRatings={!challengeNoRatings}
				/>
			) : null,
		editable,
		luxuryTaxAmount,
		minPayrollAmount,
		moreInfo,
		openRosterSpots: maxRosterSize - players.length,
		players,
		playoffsByConf,
		school,
		season,
		payroll,
		profit,
		showTradeFor: showTradeFor2,
		showTradingBlock: showTradingBlock2,
		t,
		teamOvr,
		tid,
		usePts,
	};

	const rosterBody = (
		<>
			<TopStuff {...topStuffProps} compact={refreshedLook} />

			{showSpectatorWarning ? (
				<p className="alert alert-danger d-inline-block">
					The AI will handle roster management in spectator mode.
				</p>
			) : null}

			<DataTable
				cols={cols}
				defaultSort={bySport<SortBy | "disableSort">({
					basketball: "disableSort",
					default: [defaultSortCol, "asc"],
				})}
				defaultStickyCols={window.mobile ? 0 : __SPORT === "basketball" ? 2 : 1}
				extraBulkActions={[
					...(showRelease
						? ([
								{
									onClick: async (selectedRows) => {
										if (
											!(await confirm(
												`Release ${helpers.numberWithCommas(selectedRows.map.size)} ${helpers.plural("player", selectedRows.map.size)}?`,
												{
													okText: helpers.plural(
														"Release player",
														selectedRows.map.size,
													),
												},
											))
										) {
											return;
										}
										const pids = Array.from(selectedRows.map.values()).map(
											(metadata) => {
												return metadata.pid;
											},
										);
										const response = await toWorker("main", "releasePlayer", {
											pids,
										});
										if (typeof response === "string") {
											showNotification({
												type: "error",
												text: response,
											});
										} else {
											if (typeof response === "number") {
												showUndoNotification({
													actionName: "release",
													undoKey: response,
													title: `Released ${pids.length} ${helpers.plural("player", pids.length)}`,
												});
											}

											// Clear because the selected players are no longer on this team!
											selectedRows.clear();
										}
									},
									text: "Release",
									textLong: "Release players",
								},
							] as BulkAction<"player">[])
						: []),
					...(showTradeFor2 || showTradingBlock2
						? ([
								{
									onClick: (selectedRows) => {
										let numUntradeable = 0;

										const playersByPid = groupByUnique(players, "pid");
										const pids = Array.from(selectedRows.map.values())
											.map((metadata) => {
												return metadata.pid;
											})
											.filter((pid) => {
												if (playersByPid[pid]?.untradable) {
													numUntradeable += 1;
													return false;
												}

												return true;
											});

										if (numUntradeable > 0) {
											showNotification({
												type: "error",
												text: `${numUntradeable} selected ${helpers.plural("player", numUntradeable)} ${helpers.plural("is", numUntradeable, "are")} currently untradeable!`,
											});
										}

										if (showTradeFor) {
											toWorker("actions", "tradeFor", {
												otherDpids: [],
												otherPids: pids,
												tid,
												userDpids: [],
												userPids: [],
											});
										} else {
											toWorker("actions", "addToTradingBlock", {
												pids,
											});
										}
									},
									text: showTradeFor ? "Trade for" : "Trade away",
									textLong: showTradeFor
										? "Trade for players"
										: "Trade away players",
								},
							] as BulkAction<"player">[])
						: []),
				]}
				name="Roster"
				rows={rows}
				sortableRows={
					editable
						? {
								highlightHandle: ({ index }) => index < numPlayersOnCourt,
								onChange: async ({ oldIndex, newIndex }) => {
									if (oldIndex === newIndex) {
										return;
									}
									const pids = players.map((p) => p.pid);
									const newSortedPids = arrayMove(pids, oldIndex, newIndex);
									setSortedPids(newSortedPids);
									await toWorker("main", "reorderRosterDrag", newSortedPids);
								},
								onSwap: async (index1, index2) => {
									const player1 = players[index1];
									const player2 = players[index2];
									if (!player1 || !player2) {
										throw new Error("Invalid index");
									}
									const newSortedPids = players.map((p) => p.pid);
									newSortedPids[index1] = player2.pid;
									newSortedPids[index2] = player1.pid;
									setSortedPids(newSortedPids);
									await toWorker("main", "reorderRosterDrag", newSortedPids);
								},
							}
						: undefined
				}
			/>

			{social && social.posts.length > 0 ? (
				<div className="row mt-3">
					<div className="col-lg-8 col-xl-6">
						<SocialEmbed
							moreHref={
								social.handle === undefined
									? helpers.leagueUrl(["social"])
									: helpers.leagueUrl(["social", social.handle])
							}
							moreText={social.handle === undefined ? "See more" : "Profile"}
							pictures={social.pictures}
							playerNames={social.playerNames}
							posts={social.posts}
							season={social.season}
							teams={social.teams}
							title={`${t.region} ${t.name} on the feed`}
						/>
					</div>
				</div>
			) : null}
		</>
	);

	// (The refreshed look: the team's pages as one long page, any season.)
	const teamInfo = teamInfoCache[tid];
	const hub = refreshedLook && teamInfo !== undefined;
	return (
		<>
			<MoreLinks type="team" page="roster" tid={tid} season={season} />
			{hub ? (
				<TeamHub
					abbrev={teamInfo.abbrev}
					tid={tid}
					season={season}
					currentSeason={currentSeason}
					roster={rosterBody}
				/>
			) : (
				rosterBody
			)}
		</>
	);
};

export default Roster;
