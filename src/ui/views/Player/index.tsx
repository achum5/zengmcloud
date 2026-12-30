import { ProspectReportSection } from "../../components/ProspectReport.tsx";
import { RecruitPanel } from "../../components/RecruitPanel.tsx";
import {
	COLLEGE_HOF_AWARD,
	collegeAwardShort,
	isCollegeTid,
	isSchoolTid,
} from "../../../common/college.ts";
import { DataTable } from "../../components/DataTable/index.tsx";
import { dropdownOptions } from "../../hooks/useDropdownOptions.tsx";
import Injuries from "./Injuries.tsx";
import { Recruitments } from "./Recruitments.tsx";
import { SocialEmbed } from "../../components/SocialEmbed.tsx";
import useTitleBar from "../../hooks/useTitleBar.tsx";
import { helpers } from "../../util/helpers.ts";
import { formatGameDate } from "../../../common/calendarDates.ts";
import { getCols } from "../../../common/getCols.ts";
import type { View } from "../../../common/types.ts";
import {
	SeasonIcons,
	seasonWithIconsCol,
} from "../../components/SeasonIcons.tsx";
import TopStuff from "./TopStuff.tsx";
import { wrappedSalaryPayers } from "./SalaryPayers.tsx";
import { PLAYER } from "../../../common/constants.ts";
import HideableSection from "../../components/HideableSection.tsx";
import { PlayerTradingCards } from "../../components/PlayerTradingCards.tsx";
import { TRADING_CARDS_SHOWN } from "../../../common/tradingCardsShown.ts";
import { StatsTable, type CollegeLines } from "./StatsTable.tsx";
import { useLevelSide } from "../../components/Controller/LevelSwitch.tsx";
import { useIncludeCollege } from "../../util/includeCollege.ts";
import { usePlayerTeamStats } from "./usePlayerTeamStats.ts";
import {
	highlightLeaderText,
	SeasonLink,
	wrappedMaybeBold,
} from "./common.tsx";
import { wrappedTeamAbbrevLink } from "../../components/TeamAbbrevLink.tsx";
import {
	formatCurrencyForColumn,
	wrappedCurrency,
} from "../../components/wrappedCurrency.ts";
import { groupAwards } from "../../util/groupAwards.ts";
import { InjuryIcon } from "../../components/InjuryIcon.tsx";
import { wrappedSkillsBlock } from "../../components/SkillsBlock.tsx";
import { SafeHtml } from "../../components/SafeHtml.tsx";
import { PressButton } from "../../components/PressButton.tsx";
import { SeasonNoteButton } from "../../components/SeasonNoteButton.tsx";
import { contractValueCell } from "../../util/contractValueCell.tsx";
import { useLocal } from "../../util/local.ts";
import { splitPlayerNote } from "../../../common/seasonNote.ts";
import { buildPlayerNoteLinks } from "../../util/linkifyRecap.ts";
import { wrappedSeasonAwards } from "./SeasonAwards.tsx";
import Milestones from "./Milestones.tsx";
import { PlayerPantheon } from "./PlayerPantheon.tsx";
import { last, orderBy } from "../../../common/utils.ts";
import { ratingsAreCoarse } from "../../components/RatingsStatsPopover/ratingsGradientStyle.ts";
import { ratingChangeClass } from "./ratingChangeClass.ts";
import { useState } from "react";
import {
	HistoryCaret,
	ratingsHistoryRows,
	seasonHistoryKey,
} from "./ratingsHistoryRows.tsx";

// A college player's NIL by season, in the shape of a pro's Salaries.
const NilSection = ({
	awards,
	pid,
	rows,
}: {
	awards: View<"player">["player"]["awards"];
	pid: number;
	rows: NonNullable<View<"player">["college"]>["nil"];
}) => (
	<HideableSection title="NIL">
		<DataTable
			className="datatable-negative-margin-top mb-3"
			cols={getCols(["Year", "Team", "Amount"], {
				Team: { title: "School" },
				Year: seasonWithIconsCol,
			})}
			defaultSort={[0, "asc"]}
			footer={{
				data: [
					"Total",
					null,
					helpers.formatCurrency(
						rows.reduce((sum, row) => sum + row.amount, 0) / 1000,
						"M",
					),
				],
			}}
			controls="menu"
			name="Player:NIL"
			rows={rows.map((row, i) => ({
				key: i,
				data: [
					{
						searchValue: row.season,
						sortValue: i,
						value: (
							<>
								<SeasonLink college pid={pid} season={row.season} />{" "}
								<SeasonIcons season={row.season} awards={awards} />
							</>
						),
					},
					wrappedTeamAbbrevLink({
						tid: row.tid,
						abbrev: row.abbrev,
						season: row.season,
					}),
					wrappedCurrency(row.amount / 1000, "M"),
				],
				classNames:
					row.type === "current"
						? "fw-bold"
						: row.type === "future"
							? "fst-italic"
							: undefined,
			}))}
		/>
	</HideableSection>
);

const Player2 = ({
	amateurUniform,
	appearanceTeams,
	bestPos,
	college,
	collegeSchool,
	collegeCareer,
	recruiting,
	recruitments,
	social,
	contractValues,
	canChangeProgs,
	customMenu,
	draftStatus,
	faBoard,
	events,
	feats,
	jerseyNumberInfos,
	leaders,
	noteTeammates,
	pantheon,
	pantheonSeason,
	player,
	randomDebutsForeverPids,
	ratings,
	retired,
	rumors,
	statTables,
	statSummary,
	teamColors,
	teamJersey,
	teamLookSeason,
	teamLookTid,
	teamName,
	teamURL,
	willingToSign,
}: View<"player">) => {
	const {
		challengeNoRatings,
		season: currentSeason,
		teamInfoCache,
		tradingCards,
	} = useLocal([
		"challengeNoRatings",
		"season",
		"teamInfoCache",
		"tradingCards",
	]);
	const showRatings = !challengeNoRatings || retired;
	const nilRows = college?.nil ?? [];

	// HIS PAGE ON EACH SIDE (Alex 12-06): the college side is his college
	// career only, the pro side his pro career only, where "Include college"
	// (one choice on this device for every table) puts his college lines in
	// his pro tables.
	const side = useLevelSide();
	const [includeCollege] = useIncludeCollege();
	const inCollege = isCollegeTid(player.tid);
	const hasCollegeRows = (collegeCareer?.stats.length ?? 0) > 0;
	const collegeSide = side === "college" && collegeCareer !== undefined;
	// The pro side with "Include college" (the checkbox by his buttons, Alex
	// 12-14): his whole college career on the page too - stat lines, ratings,
	// awards, NIL, feats, moves, injuries, recruiting.
	const withCollege = !collegeSide && hasCollegeRows && includeCollege;
	// His last college season (in school: all of them are).
	const lastCollegeSeason = inCollege
		? Infinity
		: (collegeCareer?.stats.at(-1)?.season ?? -Infinity);
	const isCollegeSeason = (season: number) => season <= lastCollegeSeason;
	const collegeAwards = player.awards.filter(
		(award) =>
			collegeCareer !== undefined &&
			(award.type === COLLEGE_HOF_AWARD || isCollegeSeason(award.season)),
	);
	const proAwards = player.awards.filter(
		(award) => !collegeAwards.includes(award),
	);
	// The player this side shows: the same page's player, on the college side
	// with his college career (his college lines, the schools as his teams).
	const { jerseyNumberInfos: collegeJerseyNumberInfos, ...collegeStats } =
		collegeCareer ?? { jerseyNumberInfos: undefined };
	const shownPlayer: View<"player">["player"] =
		collegeSide && collegeCareer
			? { ...player, ...collegeStats, awards: collegeAwards }
			: { ...player, awards: proAwards };
	const collegeLines: CollegeLines | undefined =
		!collegeSide && collegeCareer && hasCollegeRows
			? {
					stats: collegeCareer.stats,
					careerStats: collegeCareer.careerStats,
					careerStatsPlayoffs: collegeCareer.careerStatsPlayoffs,
					careerStatsCombined: collegeCareer.careerStatsCombined,
					awards: collegeAwards,
					awardsBySeason: Map.groupBy(
						collegeAwards.filter(
							(award) =>
								award.type === undefined ||
								award.type === "All-Star" ||
								collegeAwardShort(award.type) !== undefined,
						),
						(award) => award.season,
					),
				}
			: undefined;
	// A ratings row's team: on the pro side, a season he spent in school has
	// his school (a row in his draft year has his pro team's, once he has one).
	const ratingsTeam = (
		r: (typeof player.ratings)[number],
		i: number,
	): { tid?: number; abbrev: string } => {
		const collegeRow = collegeCareer?.ratings[i];
		return !collegeSide &&
			!((r.tid ?? -1) >= 0) &&
			collegeRow &&
			(collegeRow.tid ?? -1) >= 0
			? collegeRow
			: r;
	};
	// Ratings rows: the college side his college seasons; the pro side from
	// his draft year on (his prospect row), or all of them with his college
	// lines in.
	const ratingsRows = shownPlayer.ratings
		.map((r, i) => ({ r, i }))
		.filter(({ r }) =>
			collegeSide
				? isCollegeSeason(r.season)
				: !hasCollegeRows ||
					includeCollege ||
					player.draft.year === undefined ||
					r.season >= player.draft.year,
		);

	// What each paid season was worth against what it cost. Absent entirely
	// outside basketball, and absent for a season with no production to price
	// (future years of a deal, a season lost to injury).
	const contractValueBySeason = new Map(contractValues ?? []);
	const showContractValue = contractValueBySeason.size > 0;

	// Still a prospect: the draft he belongs to hasn't happened yet.
	const undrafted = player.tid === PLAYER.UNDRAFTED;

	// Every piece of a player's writeup hangs off the thing it is about: the
	// draft recap on his draft line, each season recap on that season's row.
	// Only hand-written text is left for the note block - except on a
	// prospect, whose note stays at the top.
	const seasonNotes = splitPlayerNote(player.note, {
		draftYear: player.draft.year,
		undrafted,
		seasonsWithStats: new Set(
			player.stats.map((ps: { season: number }) => ps.season),
		),
		seasonsWithRatings: new Set(
			player.ratings.map((r: { season: number }) => r.season),
		),
	});
	const noteLinksBySeason = buildPlayerNoteLinks(teamInfoCache, noteTeammates);

	// What hangs off a ratings row: any writeup for a year he was on a roster
	// but never played.
	const ratingsNotes = seasonNotes.byRatingsSeason;

	// Per-team career totals (bref-style team rows), fetched once and shared by
	// every stat table below.
	const teamStats = usePlayerTeamStats(
		player.pid,
		shownPlayer.stats.length,
		collegeSide ? "college" : undefined,
	);

	useTitleBar({
		title: player.name,
		customMenu,
		dropdown:
			// (A draft prospect fresh out of college has his college games.)
			player.tid !== PLAYER.UNDRAFTED || hasCollegeRows
				? {
						fields: [
							{
								key: "profile",
								label: "Player page",
								options: dropdownOptions.playerProfile,
								value: "overview",
							},
						],
						urlOverride: ({ profile }) => {
							if (profile !== "gameLog") {
								return ["player", player.pid];
							}

							// His college games on the college side, or if college was
							// his last basketball.
							const lastCollegeRow = collegeCareer?.stats.at(-1)?.season;
							if (
								lastCollegeRow !== undefined &&
								(collegeSide ||
									player.stats.length === 0 ||
									player.stats.at(-1)!.season < lastCollegeRow)
							) {
								return [
									"player_game_log",
									player.pid,
									lastCollegeRow,
									"college",
								];
							}

							let gameLogSeason;
							if (player.stats.length > 0) {
								gameLogSeason = player.stats.at(-1)!.season;
							} else if (player.ratings.length > 0) {
								gameLogSeason = last(player.ratings).season;
							} else {
								gameLogSeason = currentSeason;
							}

							return ["player_game_log", player.pid, gameLogSeason];
						},
					}
				: undefined,
	});

	const awardsGrouped = groupAwards(
		withCollege ? player.awards : shownPlayer.awards,
	);

	// Each side's feats, moves and injuries.
	// (With college included: both.)
	const shownFeats = withCollege
		? feats
		: feats.filter((e) => !!e.college === collegeSide);
	const shownEvents = withCollege
		? events
		: events.filter((e) => !!e.college === collegeSide);
	const shownInjuries =
		collegeCareer === undefined || withCollege
			? player.injuries
			: player.injuries.filter(
					(injury) => isCollegeSeason(injury.season) === collegeSide,
				);

	let hasLeader = false;
	for (const row of Object.values(leaders)) {
		if (row && (row.attrs.has("age") || row.ratings.size > 0)) {
			hasLeader = true;
			break;
		}
	}

	// Which of his ratings rows are shown coarse, to compare each with the one
	// before it on the same scale.
	const ratingsCoarse = player.ratings.map((r) =>
		ratingsAreCoarse(
			player.tid,
			r.season,
			player.draft?.year,
			player.proRatingsFrom,
			player.revealedThrough,
		),
	);

	// With daily progs, each recent season's ratings through it: tap its
	// caret to open it in the table (ratingsHistoryRows).
	const [openHistory, setOpenHistory] = useState<ReadonlySet<string>>(
		() => new Set(),
	);
	const toggleHistory = (key: string) => {
		setOpenHistory((prev) => {
			const next = new Set(prev);
			if (next.has(key)) {
				next.delete(key);
			} else {
				next.add(key);
			}
			return next;
		});
	};
	const historyBySeason = new Map(
		shownPlayer.ratings.flatMap((r) =>
			r.daily ? [[r.season, r.daily] as const] : [],
		),
	);

	const awardsBySeason = Map.groupBy(
		orderBy(
			shownPlayer.awards.filter(
				(award) =>
					award.type === undefined ||
					award.type === "All-Star" ||
					// (A college award: on the college side only.)
					(collegeSide && collegeAwardShort(award.type) !== undefined),
			),
			(award) => (award.type === undefined ? 0 : 1),
		),
		(award) => award.season,
	);

	return (
		<>
			<TopStuff
				amateurUniform={amateurUniform}
				appearanceTeams={appearanceTeams}
				bestPos={bestPos}
				canChangeProgs={canChangeProgs}
				currentSeason={currentSeason}
				// (The college side: the numbers he wore at his schools.)
				draftStatus={draftStatus}
				faBoard={faBoard}
				jerseyNumberInfos={
					collegeSide ? (collegeJerseyNumberInfos ?? []) : jerseyNumberInfos
				}
				noteTeammates={noteTeammates}
				// Only what has nowhere else to go; every writeup is on the row it is
				// about. On a prospect that is the whole note.
				displayNote={seasonNotes.leftover}
				draftRecap={seasonNotes.draftRecap}
				noteLinksBySeason={noteLinksBySeason}
				// (His college awards' badges too, with college included.)
				player={
					withCollege ? { ...shownPlayer, awards: player.awards } : shownPlayer
				}
				randomDebutsForeverPids={randomDebutsForeverPids}
				retired={retired}
				showRatings={showRatings}
				statSummary={statSummary}
				teamColors={teamColors}
				teamJersey={teamJersey}
				teamLookSeason={teamLookSeason}
				teamLookTid={teamLookTid}
				teamName={teamName}
				teamURL={teamURL}
				willingToSign={willingToSign}
				inSchool={college?.current}
				lastSchool={college?.lastSchool}
				collegeSchool={collegeSchool}
				recruit={recruiting?.recruit}
				includeCollegeToggle={!collegeSide && hasCollegeRows}
			/>

			{recruiting ? (
				<div className="mb-3">
					<h2>Recruiting</h2>
					<RecruitPanel
						key={recruiting.recruit.pid}
						recruit={recruiting.recruit}
						school={recruiting.school}
						portal={recruiting.portal}
						week={recruiting.week}
						maxTargets={recruiting.maxTargets}
						listCount={recruiting.listCount}
						showMood
					/>
				</div>
			) : null}

			{player.draft.year >= currentSeason ? (
				<ProspectReportSection
					noInjuries={shownInjuries.length > 0}
					pid={player.pid}
					mark={player}
				/>
			) : null}

			{statTables.map(({ key, name, onlyShowIf, stats, superCols }, i) => (
				<StatsTable
					awardsBySeason={awardsBySeason}
					key={key}
					name={name}
					onlyShowIf={onlyShowIf}
					stats={stats}
					superCols={superCols}
					p={shownPlayer}
					// (League leaders: the pro side's.)
					leaders={collegeSide ? {} : leaders}
					teamStats={teamStats}
					// Only the first table gets the writeup arrows. Every table lists
					// the same seasons, so repeating them five times down the page
					// would be five ways to open the same popover.
					seasonNotes={i === 0 ? seasonNotes.bySeason : undefined}
					noteLinksBySeason={i === 0 ? noteLinksBySeason : undefined}
					college={collegeLines}
					level={collegeSide ? "college" : undefined}
				/>
			))}

			<HideableSection
				title="Ratings"
				description={
					<div className="d-flex align-items-center gap-3">
						{hasLeader && showRatings ? highlightLeaderText : null}
					</div>
				}
			>
				<DataTable
					className="mb-3 datatable-negative-margin-top"
					cols={getCols(
						[
							"Year",
							"Team",
							"Age",
							"Pos",
							"Ovr",
							"Pot",
							...ratings.map((rating) => `rating:${rating}`),
							"Skills",
							"Awards",
						],
						{
							Year: seasonWithIconsCol,
							// The college side: his rows' teams are schools.
							...(collegeSide ? { Team: { title: "School" } } : {}),
						},
					)}
					defaultSort={[0, "asc"]}
					defaultStickyCols={2}
					controls="menu"
					name="Player:Ratings"
					rows={ratingsRows.flatMap(({ r, i }, k) => {
						const team = ratingsTeam(r, i);
						// A season with its ratings through it: a caret on its first
						// row, its periods above it when open (each before the row of
						// the season it comes before, where it has more than one).
						const history =
							k === 0 || ratingsRows[k - 1]!.r.season !== r.season
								? historyBySeason.get(r.season)
								: undefined;
						const historyKey = seasonHistoryKey(player.pid, r.season);
						const historyOpen =
							history !== undefined && openHistory.has(historyKey);
						return [
							...(historyOpen
								? ratingsHistoryRows({
										pid: player.pid,
										season: r.season,
										history,
										open: openHistory,
										toggle: toggleHistory,
										ratingKeys: ["ovr", "pot", ...ratings],
										before: shownPlayer.ratings[i - 1],
										beforeCoarse: ratingsCoarse[i - 1] ?? false,
										seasonRows: shownPlayer.ratings.flatMap((row, j) =>
											j >= i && row.season === r.season
												? [{ ratings: row, coarse: ratingsCoarse[j] ?? false }]
												: [],
										),
										coarse: ratingsCoarse[i]!,
										showRatings,
										sortValue: i,
									})
								: []),
							{
								key: i,
								data: [
									{
										classNames: r.godMode ? "god-mode" : undefined,
										searchValue: r.season,
										sortValue: i,
										title: r.godMode
											? "Ratings were changed in God Mode"
											: undefined,
										value: (
											<>
												{history ? (
													<button
														type="button"
														className="ratings-history-season"
														onClick={() => toggleHistory(historyKey)}
														title={`${r.season} through the season`}
														aria-expanded={historyOpen}
													>
														<HistoryCaret open={historyOpen} />
													</button>
												) : null}
												<SeasonLink
													college={
														collegeSide ||
														(team.tid !== undefined && isSchoolTid(team.tid))
													}
													pid={player.pid}
													season={r.season}
												/>{" "}
												<SeasonIcons
													season={r.season}
													awards={
														isCollegeSeason(r.season)
															? collegeAwards
															: proAwards
													}
												/>
												{r.injuryIndex !== undefined &&
												player.injuries[r.injuryIndex] ? (
													<InjuryIcon
														injury={{
															type: player.injuries[r.injuryIndex]!.type,
															gamesRemaining: -1,
														}}
													/>
												) : null}
												{ratingsNotes.get(r.season) ? (
													<SeasonNoteButton
														header={r.season}
														linksFor={noteLinksBySeason}
														sections={ratingsNotes.get(r.season)!}
														title={`Read the ${r.season} writeup`}
													/>
												) : null}
											</>
										),
									},
									wrappedTeamAbbrevLink({
										abbrev: team.abbrev,
										season: r.season,
										tid: team.tid,
									}),
									wrappedMaybeBold(leaders[r.season]?.attrs.has("age"), r.age),
									r.pos,
									...(["ovr", "pot", ...ratings] as const).map((rating) =>
										showRatings
											? {
													...wrappedMaybeBold(
														leaders[r.season]?.ratings.has(rating),
														r[rating],
													),
													classNames: ratingChangeClass(
														r[rating],
														shownPlayer.ratings[i - 1]?.[rating],
														ratingsCoarse[i]!,
														ratingsCoarse[i - 1] ?? false,
													),
												}
											: null,
									),
									wrappedSkillsBlock({
										className: "skills-alone",
										skills: r.skills,
									}),
									wrappedSeasonAwards({
										awards:
											withCollege && isCollegeSeason(r.season)
												? collegeLines?.awardsBySeason.get(r.season)
												: awardsBySeason.get(r.season),
										season: r.season,
									}),
								],
							},
						];
					})}
				/>
			</HideableSection>

			{__SPORT === "basketball" && !collegeSide ? (
				<PlayerPantheon
					pid={player.pid}
					opened={pantheonSeason}
					first={pantheon}
				/>
			) : null}

			<div className="row">
				<div className="col-6 col-md-3">
					<HideableSection title="Awards">
						{awardsGrouped.length > 0 ? (
							<table className="table table-nonfluid table-striped table-borderless table-sm player-awards">
								<tbody>
									{awardsGrouped.map((a, i) => {
										return (
											<tr key={i}>
												<td>
													{a.count > 1 ? `${a.count}x ` : null}
													{a.type} ({Object.values(a.seasons).flat().join(", ")}
													)
												</td>
											</tr>
										);
									})}
								</tbody>
							</table>
						) : null}
						{awardsGrouped.length === 0 ? <p>None</p> : null}
					</HideableSection>
				</div>
				<div className="col-6 col-md-3">
					{/* The college side: his NIL where a pro's Salaries are. */}
					{collegeSide ? null : (
						<HideableSection title="Salaries">
							<DataTable
								className="datatable-negative-margin-top mb-3"
								cols={getCols(
									showContractValue
										? ["Year", "Team", "Amount", "Contract Value"]
										: ["Year", "Team", "Amount"],
									{ Year: seasonWithIconsCol },
								)}
								defaultSort={[0, "asc"]}
								footer={{
									data: [
										"Total",
										null,
										formatCurrencyForColumn(player.salariesTotal, "M"),
										...(showContractValue ? [null] : []),
									],
								}}
								controls="menu"
								name="Player:Salaries"
								rows={player.salaries.map((s, i) => {
									return {
										key: i,
										data: [
											{
												searchValue: s.season,
												sortValue: i,
												value: (
													<>
														<SeasonLink pid={player.pid} season={s.season} />{" "}
														<SeasonIcons
															season={s.season}
															awards={player.awards}
														/>
													</>
												),
											},
											wrappedSalaryPayers(s),
											wrappedCurrency(s.amount, "M"),
											...(showContractValue
												? [
														contractValueCell(
															contractValueBySeason.get(s.season),
														),
													]
												: []),
										],
										classNames:
											s.type === "current"
												? "fw-bold"
												: s.type === "future"
													? "fst-italic"
													: undefined,
									};
								})}
							/>
						</HideableSection>
					)}
					{collegeSide || (withCollege && nilRows.length > 0) ? (
						<NilSection
							pid={player.pid}
							awards={collegeAwards}
							rows={nilRows}
						/>
					) : null}
				</div>
				<div className="col-md-6">
					<HideableSection title="Statistical Feats">
						<div
							className="small-scrollbar"
							style={{
								maxHeight: 500,
								overflowY: "auto",
							}}
						>
							{shownFeats.map((e) => {
								return (
									<p key={e.eid}>
										<b>
											{e.date !== undefined
												? formatGameDate(e.date, "withYear")
												: e.season}
										</b>
										: <SafeHtml dirty={e.text} />
									</p>
								);
							})}
						</div>
						{shownFeats.length === 0 ? <p>None</p> : null}
					</HideableSection>
				</div>
			</div>

			{recruitments && (collegeSide || withCollege || !collegeCareer) ? (
				<HideableSection title="Recruiting History">
					<Recruitments rows={recruitments} />
				</HideableSection>
			) : null}

			<div className="row">
				<div className="col-md-6 col-lg-4">
					<HideableSection title="Injuries">
						<Injuries injuries={shownInjuries} showRatings={showRatings} />
					</HideableSection>
				</div>
				<div className="col-md-6 col-lg-8">
					<HideableSection title="Transactions">
						{shownEvents.map((e) => {
							return (
								<p key={e.eid}>
									<b>
										{e.date !== undefined
											? formatGameDate(e.date, "withYear")
											: e.season}
									</b>
									: <SafeHtml dirty={e.text} />
									{e.pressTids ? (
										<PressButton eid={e.eid} tids={e.pressTids} />
									) : null}
								</p>
							);
						})}
						{shownEvents.length === 0 ? <p>None</p> : null}
					</HideableSection>
					{!collegeSide && rumors.length > 0 ? (
						<HideableSection title="Rumors">
							{rumors.map((e) => (
								<p key={e.eid}>
									{e.date !== undefined ? (
										<>
											<b>{formatGameDate(e.date, "withYear")}</b>:{" "}
										</>
									) : null}
									<SafeHtml dirty={e.text} />
								</p>
							))}
						</HideableSection>
					) : null}
				</div>
			</div>

			{!collegeSide && social && social.posts.length > 0 ? (
				<div className="row">
					<div className="col-lg-8 col-xl-6">
						<HideableSection title="Feed">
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
								title={`${player.name} on the feed`}
							/>
						</HideableSection>
					</div>
				</div>
			) : null}

			{__SPORT === "basketball" && !collegeSide ? (
				<Milestones pid={player.pid} />
			) : null}

			{__SPORT === "basketball" &&
			TRADING_CARDS_SHOWN &&
			tradingCards &&
			!collegeSide ? (
				<div className="row" style={{ marginBottom: "-1rem" }}>
					<div className="col">
						<HideableSection title="Cards">
							<PlayerTradingCards pid={player.pid} />
						</HideableSection>
					</div>
				</div>
			) : null}
		</>
	);
};

export default Player2;
