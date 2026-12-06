import { isCollegeTid } from "../../../common/college.ts";
import { DataTable } from "../../components/DataTable/index.tsx";
import { dropdownOptions } from "../../hooks/useDropdownOptions.tsx";
import Injuries from "./Injuries.tsx";
import { SocialEmbed } from "../../components/SocialEmbed.tsx";
import useTitleBar from "../../hooks/useTitleBar.tsx";
import { helpers } from "../../util/helpers.ts";
import { formatGameDate } from "../../../common/calendarDates.ts";
import { getCols } from "../../../common/getCols.ts";
import type { View } from "../../../common/types.ts";
import { SeasonIcons } from "../../components/SeasonIcons.tsx";
import TopStuff from "./TopStuff.tsx";
import { wrappedSalaryPayers } from "./SalaryPayers.tsx";
import { PLAYER } from "../../../common/constants.ts";
import HideableSection from "../../components/HideableSection.tsx";
import { PlayerTradingCards } from "../../components/PlayerTradingCards.tsx";
import { StatsTable } from "./StatsTable.tsx";
import { usePlayerTeamStats } from "./usePlayerTeamStats.ts";
import { highlightLeaderText, MaybeBold, SeasonLink } from "./common.tsx";
import { wrappedTeamAbbrevLink } from "../../components/TeamAbbrevLink.tsx";
import { wrappedCurrency } from "../../components/wrappedCurrency.ts";
import { groupAwards } from "../../util/groupAwards.ts";
import { InjuryIcon } from "../../components/InjuryIcon.tsx";
import { SkillsBlock } from "../../components/SkillsBlock.tsx";
import { SafeHtml } from "../../components/SafeHtml.tsx";
import { PressButton } from "../../components/PressButton.tsx";
import { SeasonNoteButton } from "../../components/SeasonNoteButton.tsx";
import { contractValueCell } from "../../util/contractValueCell.tsx";
import { useLocal } from "../../util/local.ts";
import { splitPlayerNote } from "../../../common/seasonNote.ts";
import { buildPlayerNoteLinks } from "../../util/linkifyRecap.ts";
import { wrappedSeasonAwards } from "./SeasonAwards.tsx";
import Milestones from "./Milestones.tsx";
import { last, orderBy } from "../../../common/utils.ts";
import { ratingsAreCoarse } from "../../components/RatingsStatsPopover/ratingsGradientStyle.ts";
import { ratingChangeClass } from "./ratingChangeClass.ts";

const NO_AWARDS = new Map();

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
			hideAllControls
			name="Player:NIL"
			rows={rows.map((row, i) => ({
				key: i,
				data: [
					{
						searchValue: row.season,
						sortValue: i,
						value: (
							<>
								<SeasonLink pid={pid} season={row.season} />{" "}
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
	social,
	contractValues,
	customMenu,
	events,
	feats,
	jerseyNumberInfos,
	leaders,
	noteTeammates,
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

	// What each paid season was worth against what it cost. Absent entirely
	// outside basketball, and absent for a season with no production to price
	// (future years of a deal, a season lost to injury).
	const contractValueBySeason = new Map(contractValues ?? []);
	const showContractValue = contractValueBySeason.size > 0;

	// Still a prospect: the draft he belongs to hasn't happened yet.
	const undrafted = player.tid === PLAYER.UNDRAFTED;

	// Every piece of a player's writeup hangs off the thing it is about: the
	// draft recap on his draft line, the scouting report on his draft season's
	// ratings row, each season recap on that season's row. Only hand-written
	// text is left for the note block - except on a prospect, whose scouting
	// report IS his page and stays at the top.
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

	// What hangs off a ratings row: the scouting report on the draft season
	// (it was filed a year early, under a season he has no row for at all), and
	// any writeup for a year he was on a roster but never played.
	const ratingsNotes = new Map(seasonNotes.byRatingsSeason);
	if (seasonNotes.scouting.length > 0 && player.draft.year !== undefined) {
		ratingsNotes.set(player.draft.year, [
			...seasonNotes.scouting,
			...(ratingsNotes.get(player.draft.year) ?? []),
		]);
	}

	// Per-team career totals (bref-style team rows), fetched once and shared by
	// every stat table below.
	const teamStats = usePlayerTeamStats(player.pid, player.stats.length);

	useTitleBar({
		title: player.name,
		customMenu,
		dropdown:
			// (A draft prospect fresh out of college has his college games.)
			player.tid !== PLAYER.UNDRAFTED || (college?.rows.length ?? 0) > 0
				? {
						fields: [
							{
								key: "profile",
								options: dropdownOptions.playerProfile,
								value: "overview",
							},
						],
						urlOverride: ({ profile }) => {
							if (profile !== "gameLog") {
								return ["player", player.pid];
							}

							// His college games, while he's in college or if college was
							// his last basketball.
							const lastCollegeSeason = college?.rows.at(-1)?.season;
							if (
								lastCollegeSeason !== undefined &&
								(player.stats.length === 0 ||
									player.stats.at(-1)!.season < lastCollegeSeason)
							) {
								return [
									"player_game_log",
									player.pid,
									lastCollegeSeason,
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

	const awardsGrouped = groupAwards(player.awards);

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
		),
	);

	const awardsBySeason = Map.groupBy(
		orderBy(
			player.awards.filter(
				(award) => award.type === undefined || award.type === "All-Star",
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
				currentSeason={currentSeason}
				jerseyNumberInfos={jerseyNumberInfos}
				noteTeammates={noteTeammates}
				// Only what has nowhere else to go; every writeup is on the row it is
				// about. On a prospect that is the whole note, scouting and all.
				displayNote={seasonNotes.leftover}
				// A prospect's note IS his scouting report, filed under the season
				// before his draft. That year is noise on a page about a player who
				// hasn't played yet, and reads as if it were his draft year. The
				// header is still parsed (it scopes the writeup's links); only the
				// "[YYYY]" label is dropped at render.
				hideSeasonLabels={undrafted}
				draftRecap={seasonNotes.draftRecap}
				noteLinksBySeason={noteLinksBySeason}
				player={player}
				randomDebutsForeverPids={randomDebutsForeverPids}
				retired={retired}
				showRatings={showRatings}
				statSummary={statSummary}
				teamColors={teamColors}
				teamJersey={teamJersey}
				teamLookSeason={teamLookSeason}
				teamName={teamName}
				teamURL={teamURL}
				willingToSign={willingToSign}
				inSchool={college?.current}
				lastSchool={college?.lastSchool}
			/>

			{statTables.map(({ key, name, onlyShowIf, stats, superCols }, i) => (
				<StatsTable
					awardsBySeason={awardsBySeason}
					key={key}
					name={name}
					onlyShowIf={onlyShowIf}
					stats={stats}
					superCols={superCols}
					p={player}
					leaders={leaders}
					teamStats={teamStats}
					// Only the first table gets the writeup arrows. Every table lists
					// the same seasons, so repeating them five times down the page
					// would be five ways to open the same popover.
					seasonNotes={i === 0 ? seasonNotes.bySeason : undefined}
					noteLinksBySeason={i === 0 ? noteLinksBySeason : undefined}
				/>
			))}

			{college && college.rows.length > 0 ? (
				// His college seasons: the same table, the schools as his teams.
				<StatsTable
					awardsBySeason={NO_AWARDS}
					disableSelection
					name="College"
					teamTitle="School"
					stats={statTables[0]!.stats}
					p={{
						...player,
						stats: college.rows as any,
						careerStats: college.career as any,
						careerStatsPlayoffs: college.careerPlayoffs as any,
						careerStatsCombined: college.careerCombined as any,
					}}
					leaders={{}}
				/>
			) : null}

			<HideableSection
				title="Ratings"
				description={hasLeader && showRatings ? highlightLeaderText : null}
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
						// Still in school: his rows' teams are schools.
						isCollegeTid(player.tid)
							? { Team: { title: "School" } }
							: undefined,
					)}
					defaultSort={[0, "asc"]}
					defaultStickyCols={2}
					hideAllControls
					name="Player:Ratings"
					rows={player.ratings.map((r, i) => {
						return {
							key: i,
							data: [
								{
									searchValue: r.season,
									sortValue: i,
									value: (
										<>
											<SeasonLink pid={player.pid} season={r.season} />{" "}
											<SeasonIcons season={r.season} awards={player.awards} />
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
													header={
														r.season === player.draft.year
															? `Scouting report — ${player.draft.year} draft`
															: r.season
													}
													id={`ratings-note-${r.season}`}
													linksFor={noteLinksBySeason}
													sections={ratingsNotes.get(r.season)!}
													title={
														r.season === player.draft.year
															? "Read the scouting report"
															: `Read the ${r.season} writeup`
													}
												/>
											) : null}
										</>
									),
								},
								wrappedTeamAbbrevLink({
									abbrev: r.abbrev,
									season: r.season,
									tid: r.tid,
								}),
								<MaybeBold bold={leaders[r.season]?.attrs.has("age")}>
									{r.age}
								</MaybeBold>,
								r.pos,
								...(["ovr", "pot", ...ratings] as const).map((rating) =>
									showRatings
										? {
												value: (
													<MaybeBold
														bold={leaders[r.season]?.ratings.has(rating)}
													>
														{r[rating]}
													</MaybeBold>
												),
												classNames: ratingChangeClass(
													r[rating],
													player.ratings[i - 1]?.[rating],
													ratingsCoarse[i]!,
													ratingsCoarse[i - 1] ?? false,
												),
											}
										: null,
								),
								<SkillsBlock className="skills-alone" skills={r.skills} />,
								wrappedSeasonAwards({
									awards: awardsBySeason.get(r.season),
									season: r.season,
								}),
							],
						};
					})}
				/>
			</HideableSection>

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
					{/* In college: his NIL where a pro's Salaries are. */}
					{isCollegeTid(player.tid) ? null : (
						<HideableSection title="Salaries">
							<DataTable
								className="datatable-negative-margin-top mb-3"
								cols={getCols(
									showContractValue
										? ["Year", "Team", "Amount", "Contract Value"]
										: ["Year", "Team", "Amount"],
								)}
								defaultSort={[0, "asc"]}
								footer={{
									data: [
										"Total",
										null,
										helpers.formatCurrency(player.salariesTotal, "M"),
										...(showContractValue ? [null] : []),
									],
								}}
								hideAllControls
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
					{isCollegeTid(player.tid) || nilRows.some((row) => row.amount > 0) ? (
						<NilSection
							pid={player.pid}
							awards={player.awards}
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
							{feats.map((e) => {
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
						{feats.length === 0 ? <p>None</p> : null}
					</HideableSection>
				</div>
			</div>

			<div className="row">
				<div className="col-md-6 col-lg-4">
					<HideableSection title="Injuries">
						<Injuries injuries={player.injuries} showRatings={showRatings} />
					</HideableSection>
				</div>
				<div className="col-md-6 col-lg-8">
					<HideableSection title="Transactions">
						{events.map((e) => {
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
						{events.length === 0 ? <p>None</p> : null}
					</HideableSection>
					{rumors.length > 0 ? (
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

			{social && social.posts.length > 0 ? (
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

			{__SPORT === "basketball" ? <Milestones pid={player.pid} /> : null}

			{__SPORT === "basketball" && tradingCards ? (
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
