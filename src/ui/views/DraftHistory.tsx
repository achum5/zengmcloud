import { photoOf } from "../../common/playerPhoto.ts";
import { Fragment, useState } from "react";
import { DataTable } from "../components/DataTable/index.tsx";
import { MoreLinks } from "../components/MoreLinks.tsx";
import { MaybeLink } from "../components/MaybeLink.tsx";
import { PlayerRecaps } from "../components/PlayerRecaps.tsx";
import useTitleBar from "../hooks/useTitleBar.tsx";
import { helpers } from "../util/helpers.ts";
import { toWorker } from "../util/toWorker.ts";
import { getCols } from "../../common/getCols.ts";
import { useLocal } from "../util/local.ts";
import { useAction } from "../util/useAction.ts";
import type { SchoolInfo, View } from "../../common/types.ts";
import { sidOfTid } from "../../common/college.ts";
import { PLAYER } from "../../common/constants.ts";
import { wrappedAgeAtDeath } from "../components/AgeAtDeath.tsx";
import { wrappedPlayerNameLabels } from "../components/PlayerNameLabels.tsx";
import { PlayerFaceEditButton } from "../components/PlayerFaceEditButton.tsx";
import { wrappedTeamAbbrevLink } from "../components/TeamAbbrevLink.tsx";
import { orderBy } from "../../common/utils.ts";
import type { DataTableRow } from "../components/DataTable/index.tsx";
import { wrappedDraftAbbrev } from "../components/DraftAbbrev.tsx";
import { downloadFile } from "../util/downloadFile.ts";
import { wrappedSkillsBlock } from "../components/SkillsBlock.tsx";
import { getCol } from "../../common/getCol.ts";
import { bySport } from "../../common/sportFunctions.ts";
import { SeasonNoteButton } from "../components/SeasonNoteButton.tsx";
import { splitPlayerNote } from "../../common/seasonNote.ts";
import { buildPlayerNoteLinks } from "../util/linkifyRecap.ts";
import { DraftWalkButton } from "../components/DraftWalkButton.tsx";

// THE CLASS IN A FEW LINES: its first pick, its best, its honors - the top of
// the page, and of a class's quick look (LinkPreview), unlinked (linked
// false).
export const DraftSummary = ({
	linked = true,
	players,
	summaryStat,
}: {
	linked?: boolean;
	players: View<"draftHistory">["players"];
	summaryStat: View<"draftHistory">["summaryStat"];
}) => {
	const col = getCol(`stat:${summaryStat}`);
	const statText = <span title={col.desc}>{col.title}</span>;

	const formatStat = (p: (typeof players)[number]) =>
		helpers.roundStat(p.careerStats[summaryStat], summaryStat);
	const formatDraft = (p: (typeof players)[number]) =>
		p.draft.round === 0 ? "undrafted" : `${p.draft.round}-${p.draft.pick}`;

	const firstPick = players.find(
		(p) => p.draft.round === 1 && p.draft.pick === 1,
	);

	const mostStat = orderBy(
		players,
		(p) => p.careerStats[summaryStat] ?? -Infinity,
		"desc",
	).slice(0, 3);

	const summaryRows = [];

	if (firstPick) {
		summaryRows.push(
			<>
				<b>1st Pick:</b>{" "}
				<MaybeLink
					href={helpers.leagueUrl(["player", firstPick.pid])}
					linked={linked}
				>
					{firstPick.firstName} {firstPick.lastName}
				</MaybeLink>{" "}
				({formatStat(firstPick)} {statText})
			</>,
		);
	}

	const roys = players.filter((p) => p.awardCounts.roy > 0);
	if (roys.length > 0) {
		summaryRows.push(
			<>
				<b>{helpers.plural("Rookie", roys.length)} of the Year:</b>{" "}
				{roys.map((p, i) => (
					<Fragment key={p.pid}>
						<MaybeLink
							href={helpers.leagueUrl(["player", p.pid])}
							linked={linked}
						>
							{p.firstNameShort} {p.lastName}
						</MaybeLink>{" "}
						({formatStat(p)}, {formatDraft(p)})
						{i < roys.length - 1 ? ", " : null}
					</Fragment>
				))}
			</>,
		);
	}

	if (
		mostStat.length > 0 &&
		mostStat.some((p) => p.careerStats[summaryStat] !== 0)
	) {
		summaryRows.push(
			<>
				<b>
					Most{" "}
					{bySport({
						baseball: col.title,
						basketball: col.desc,
						football: col.desc,
						hockey: col.desc,
					})}
					:
				</b>{" "}
				{mostStat.map((p, i) => (
					<Fragment key={p.pid}>
						<MaybeLink
							href={helpers.leagueUrl(["player", p.pid])}
							linked={linked}
						>
							{p.firstNameShort} {p.lastName}
						</MaybeLink>{" "}
						({formatStat(p)}, {formatDraft(p)})
						{i < mostStat.length - 1 ? ", " : null}
					</Fragment>
				))}
			</>,
		);
	}

	type AwardKey = "allStar" | "mvp" | "champ" | "hof";

	const [expanded, setExpanded] = useState<AwardKey[]>([]);

	const awards: {
		key: AwardKey;
		title: string;
	}[] = [
		{
			key: "champ",
			title: "Champion",
		},
		{
			key: "allStar",
			title: "All-Star",
		},
		{
			key: "mvp",
			title: "MVP",
		},
		{
			key: "hof",
			title: "Hall of Famer",
		},
	];
	for (const { key, title } of awards) {
		const filtered = orderBy(
			players.filter((p) => p.awardCounts[key] > 0),
			[
				(p) => p.awardCounts[key],
				(p) => p.careerStats[summaryStat] ?? -Infinity,
			],
			["desc", "desc"],
		);
		const count = filtered.length;
		if (count > 0) {
			const display = expanded.includes(key)
				? filtered
				: filtered.slice(0, count === 4 ? 4 : 3);
			const excess = count - display.length;

			summaryRows.push(
				<>
					<b>
						{count} {helpers.plural(title, count)}
					</b>{" "}
					{display.map((p, i) => (
						<Fragment key={p.pid}>
							<MaybeLink
								href={helpers.leagueUrl(["player", p.pid])}
								linked={linked}
							>
								{p.firstNameShort} {p.lastName}
							</MaybeLink>{" "}
							({key !== "hof" ? `${p.awardCounts[key]}x, ` : null}
							{formatDraft(p)}){i < display.length - 1 ? ", " : null}
						</Fragment>
					))}
					{excess > 0 && !linked ? <>, {excess} more</> : null}
					{excess > 0 && linked ? (
						<>
							,{" "}
							<button
								type="button"
								className="btn btn-link p-0 border-0 align-baseline"
								onClick={() => {
									setExpanded([...expanded, key]);
								}}
							>
								{excess} more
							</button>
						</>
					) : null}
				</>,
			);
		} else {
			summaryRows.push(
				<>
					<b>0 {title}s</b>
				</>,
			);
		}
	}

	return (
		<p>
			{summaryRows.map((row, i) => (
				<Fragment key={i}>
					{i > 0 ? <br /> : null}
					{row}
				</Fragment>
			))}
		</p>
	);
};

const ExportButton = ({ season }: { season: number }) => {
	const { busy: exporting, run } = useAction();
	return (
		<button
			className="btn btn-secondary"
			disabled={exporting}
			onClick={() =>
				run(async () => {
					const { filename, json } = await toWorker(
						"main",
						"exportDraftClass",
						{ season },
					);
					downloadFile(filename, json, "application/json");
				})
			}
		>
			Export draft class
		</button>
	);
};

// A pick's school: a link to the History of the school he left (or his
// college's school), or the name of a college that isn't one of the
// league's schools.
export const collegeCell = (
	p: { college?: string; collegeTid?: number; draft: { year: number } },
	schoolInfoCache: SchoolInfo[],
) => {
	const school =
		p.collegeTid === undefined
			? undefined
			: schoolInfoCache[sidOfTid(p.collegeTid)];
	if (school) {
		return {
			value: (
				<a
					href={helpers.leagueUrl([
						"team_history",
						`${school.abbrev}_${p.collegeTid}`,
					])}
					title={`${school.region} ${school.name}`}
				>
					{school.abbrev}
				</a>
			),
			sortValue: school.abbrev,
			searchValue: `${school.abbrev} ${school.region} ${school.name}`,
		};
	}
	return p.college ?? null;
};

const DraftHistory = ({
	players,
	season,
	stats,
	summaryStat,
	teamsByTid,
}: View<"draftHistory">) => {
	const {
		challengeNoRatings,
		collegeLevel,
		draftType,
		schoolInfoCache,
		userTid,
		teamInfoCache,
		startingSeason,
	} = useLocal([
		"challengeNoRatings",
		"collegeLevel",
		"draftType",
		"schoolInfoCache",
		"userTid",
		"teamInfoCache",
		"startingSeason",
	]);
	// A league with the college level: each pick's school.
	const showCollege = !!collegeLevel && schoolInfoCache.length > 0;

	const noDraft = draftType === "freeAgents";

	useTitleBar({
		title: noDraft ? "Prospects History" : "Draft History",
		jumpTo: true,
		jumpToSeason: season,
		dropdown: {
			fields: [
				{
					key: "season",
					options: { type: "seasons", pastDrafts: true },
					value: season,
				},
			],
			view: "draftHistory",
		},
	});

	const redraft = players.some((p) => p.redraft !== undefined);

	// Where each pick fell overall, for the redraft's rise or fall: a round
	// starts after every pick of the rounds before it, as many as the class
	// shows (real-players classes can be missing a pick or two).
	const picksByRound = new Map<number, number>();
	for (const p of players) {
		if (p.draft.round >= 1) {
			picksByRound.set(
				p.draft.round,
				Math.max(picksByRound.get(p.draft.round) ?? 0, p.draft.pick),
			);
		}
	}
	const overallPick = (draft: { round: number; pick: number }) => {
		if (draft.round < 1) {
			return undefined;
		}
		let overall = draft.pick;
		for (let round = 1; round < draft.round; round++) {
			overall += picksByRound.get(round) ?? 0;
		}
		return overall;
	};

	const superCols = [
		{
			title: "",
			colspan: (redraft ? 4 : 3) + (showCollege ? 1 : 0),
		},
		{
			title: noDraft ? "As Prospect" : "At Draft",
			colspan: 5,
		},
		{
			title: "Current",
			colspan: 5,
		},
		{
			title: "Peak",
			colspan: 4,
		},
		{
			title: "Career Stats",
			colspan: stats.length,
		},
	];

	const cols = getCols([
		"Pick",
		...(redraft ? ["Redraft"] : []),
		"Name",
		"Pos",
		...(showCollege ? ["College"] : []),
		"Team",
		"Age",
		"Ovr",
		"Pot",
		"Skills",
		"Team",
		"Age",
		"Ovr",
		"Pot",
		"Skills",
		"Age",
		"Ovr",
		"Pot",
		"Skills",
		...stats.map((stat) => `stat:${stat}`),
	]);

	// A pick's writeup is about this page's own row, so it opens from it. Team
	// names only - the class hasn't played together, so there are no teammates
	// to link.
	const noteLinksBySeason = buildPlayerNoteLinks(teamInfoCache);

	const rows: DataTableRow<"player">[] = players.map((p) => {
		const showRatings = !challengeNoRatings || p.currentTid === PLAYER.RETIRED;

		// Only the draft-year section: the rest of a career belongs on his page,
		// not next to the pick that started it.
		const { draftRecap } = splitPlayerNote(p.note, {
			draftYear: p.draft.year,
			undrafted: false,
			seasonsWithStats: new Set(),
			seasonsWithRatings: new Set(),
		});

		const wrappedName = wrappedPlayerNameLabels({
			awards: p.awards,
			pid: p.pid,
			season,
			defaultWatch: p.watch,
			firstName: p.firstName,
			firstNameShort: p.firstNameShort,
			lastName: p.lastName,
		});

		// The same button, for the same reason, as Draft Scouting: a player still
		// on a photo is the one worth converting to a face, so that is the only
		// row that gets one. It matters more here, because a class drops off the
		// scouting page the moment it is drafted - after that this is the only
		// list those players appear on together.
		const nameCell = p.imgURL
			? {
					...wrappedName,
					value: (
						<div className="d-flex align-items-center">
							<div className="flex-grow-1">{wrappedName.value}</div>
							<PlayerFaceEditButton
								firstName={p.firstName}
								lastName={p.lastName}
								pid={p.pid}
								season={season}
							/>
						</div>
					),
				}
			: wrappedName;

		return {
			key: p.pid,
			metadata: {
				type: "player",
				pid: p.pid,
				season: {
					export: season,
					default: "career",
				},
				playoffs: "regularSeason",
			},
			data: [
				{
					value: (
						<>
							{p.draft.round >= 1 ? `${p.draft.round}-${p.draft.pick}` : null}
							{draftRecap.length > 0 ? (
								<SeasonNoteButton
									header={`${p.firstName} ${p.lastName}`}
									linksFor={noteLinksBySeason}
									sections={draftRecap}
									title={`Read the writeup for ${p.firstName} ${p.lastName}`}
								/>
							) : null}
							{/* (His pick in 3D: a pick with a face to put the cap on -
							    see the worker's headlineScene.) */}
							{__SPORT === "basketball" &&
							p.draft.round >= 1 &&
							!photoOf(p.imgURL) ? (
								<DraftWalkButton
									pid={p.pid}
									name={`${p.firstName} ${p.lastName}`}
								/>
							) : null}
						</>
					),
					// The column sorts with sortType "draftPick", which parses the
					// "round-pick" STRING - so hand it exactly what the plain cell
					// used to be, or every pick sorts as an unparseable value.
					searchValue:
						p.draft.round >= 1 ? `${p.draft.round}-${p.draft.pick}` : "",
					sortValue:
						p.draft.round >= 1 ? `${p.draft.round}-${p.draft.pick}` : undefined,
				},
				...(redraft
					? [
							{
								value:
									p.redraft === undefined
										? null
										: (() => {
												const overall = overallPick(p.draft);
												return (
													<>
														{p.redraft}
														{overall !== undefined && overall !== p.redraft ? (
															<span
																className={
																	overall > p.redraft
																		? "rd-cell rd-up"
																		: "rd-cell rd-down"
																}
															>
																<span className="rd-arrow">
																	{overall > p.redraft ? "▲" : "▼"}
																	{Math.abs(overall - p.redraft)}
																</span>
															</span>
														) : null}
													</>
												);
											})(),
								sortValue: p.redraft,
								searchValue: p.redraft === undefined ? "" : String(p.redraft),
							},
						]
					: []),
				nameCell,
				p.pos,
				...(showCollege ? [collegeCell(p, schoolInfoCache)] : []),
				wrappedDraftAbbrev(
					{
						originalTid: p.draft.originalTid,
						tid: p.draft.tid,
						originalT: teamsByTid[p.draft.originalTid],
						t: teamsByTid[p.draft.tid],
					},
					teamInfoCache,
				),
				p.draft.age,
				showRatings ? p.draft.ovr : null,
				showRatings ? p.draft.pot : null,
				wrappedSkillsBlock({
					className: "skills-alone",
					skills: p.draft.skills,
				}),
				wrappedTeamAbbrevLink({
					tid: p.currentTid,
					abbrev: p.currentAbbrev,
				}),
				wrappedAgeAtDeath(p.currentAge, p.ageAtDeath),
				showRatings ? p.currentOvr : null,
				showRatings ? p.currentPot : null,
				wrappedSkillsBlock({
					className: "skills-alone",
					skills: p.currentSkills,
				}),
				p.peakAge,
				showRatings ? p.peakOvr : null,
				showRatings ? p.peakPot : null,
				wrappedSkillsBlock({ className: "skills-alone", skills: p.peakSkills }),
				...stats.map((stat) => helpers.roundStat(p.careerStats[stat], stat)),
			],
			classNames: {
				"table-danger": p.hof,
				"table-info": p.draft.tid === userTid,
			},
		};
	});

	return (
		<>
			<MoreLinks
				type="draft"
				page="draft_history"
				draftType={draftType}
				season={season}
			/>

			{/* The class's writeups live here and nowhere else: this is the page
			    you're on when you're thinking about the class. It stays away until
			    the draft has actually been run (there is nothing true to say about
			    a pick nobody has made yet) and removes itself again the moment
			    every member of the class has a note. Skipped for the fake draft
			    classes generated before the league started, which have nothing
			    worth writing up. */}
			{season >= startingSeason ? (
				<div className="d-flex flex-wrap gap-4 mb-3">
					<PlayerRecaps
						season={season}
						filter="draftPicks"
						heading="Draft Class Writeups (AI)"
					/>
				</div>
			) : null}

			<DraftSummary key={season} players={players} summaryStat={summaryStat} />

			<p>
				Players drafted by your team are{" "}
				<span className="text-info">highlighted in blue</span>. Players in the
				Hall of Fame are <span className="text-danger">highlighted in red</span>
				.
			</p>

			<ExportButton season={season} />

			<DataTable
				cols={cols}
				defaultSort={[0, "asc"]}
				defaultStickyCols={window.mobile ? 1 : 2}
				name="DraftHistory"
				rows={rows}
				superCols={superCols}
			/>
		</>
	);
};

export default DraftHistory;
