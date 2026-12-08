import { useState } from "react";
import { DataTable } from "../../components/DataTable/index.tsx";
import { helpers } from "../../util/helpers.ts";
import { toWorker } from "../../util/toWorker.ts";
import { confirm } from "../../util/confirm.tsx";
import { getCols } from "../../../common/getCols.ts";
import type { View } from "../../../common/types.ts";
import { WEBSITE_ROOT } from "../../../common/constants.ts";
import { wrappedPlayerNameLabels } from "../../components/PlayerNameLabels.tsx";
import type { DataTableRow } from "../../components/DataTable/index.tsx";
import { downloadFile } from "../../util/downloadFile.ts";
import { LeagueFileUpload } from "../../components/LeagueFileUpload.tsx";
import { PlayerFaceEditButton } from "../../components/PlayerFaceEditButton.tsx";
import { collegeStandingsUrlParts, draftPct } from "../../../common/college.ts";
import { wrappedHeight } from "../../components/Height.tsx";
import { wrappedWeight } from "../../components/Weight.tsx";
import { CountryFlag } from "../../components/CountryFlag.tsx";
import { Stars } from "../../components/CollegeNil.tsx";
import type { Col, SuperCol } from "../../../common/types.ts";

type Prospect = View<"draftScouting">["seasons"][0]["players"][number];

// The yearly view's college stat columns (per game, his season at school).
const STATS = [
	"gp",
	"min",
	"pts",
	"trb",
	"ast",
	"stl",
	"blk",
	"tov",
	"fgp",
	"tpp",
	"ftp",
	"tsp",
	"per",
] as const;

const DraftClass = ({
	challengeNoRatings,
	collegeLevel,
	detailed,
	fantasyDraft,
	godMode,
	offset,
	players,
	ratingKeys,
	season,
	statsSeason,
}: {
	challengeNoRatings: boolean;
	collegeLevel: boolean;
	// Global Settings: one class with every prospect's full detail.
	detailed?: boolean;
	fantasyDraft: boolean;
	godMode: boolean;
	offset: number;
	players: Prospect[];
	ratingKeys?: readonly string[];
	season: number;
	statsSeason?: number;
}) => {
	const [showImportForm, setShowImportForm] = useState(false);
	const [status, setStatus] = useState<"exporting" | "loading" | undefined>();

	// The coming draft's college underclassmen: each one's chance of being
	// in it.
	const showChance = players.some((p) => p.draftChance !== undefined);
	const cols = getCols(
		collegeLevel
			? [
					"#",
					"Name",
					"Pos",
					"College",
					...(showChance ? ["%"] : []),
					"Age",
					"Ovr",
					"Pot",
				]
			: ["#", "Name", "Pos", "Age", "Ovr", "Pot"],
		{
			"%": {
				title: "Draft",
				desc: "Chance he leaves school for this draft",
			},
			...(collegeLevel
				? {
						Ovr: {
							desc: "Overall rating now (projected on draft day)",
						},
					}
				: {}),
		},
	);

	const rows: DataTableRow<"player">[] = players.map((p) => {
		const wrappedName = wrappedPlayerNameLabels({
			pid: p.pid,
			collegeSideLink: collegeLevel,
			season,
			skills: p.skills,
			defaultWatch: p.watch,
			firstName: p.firstNameShort,
			firstNameShort: p.firstNameShort,
			lastName: p.lastName,
		});

		return {
			key: p.pid,
			metadata: {
				type: "player",
				pid: p.pid,
				season,
				playoffs: "regularSeason",
			},
			data: [
				p.rank,
				{
					...wrappedName,
					value: (
						<div className="d-flex align-items-center">
							<div className="flex-grow-1">{wrappedName.value}</div>
							{/* A prospect still on a photo is the one you'd want to convert
							    to a face, so that's the only row that gets a button. */}
							{p.imgURL ? (
								<PlayerFaceEditButton
									firstName={p.firstName}
									lastName={p.lastName}
									pid={p.pid}
									season={season}
								/>
							) : null}
						</div>
					),
				},
				p.pos,
				...(collegeLevel
					? [
							p.school
								? {
										value: (
											<a
												href={helpers.leagueUrl([
													"roster",
													`${p.school.abbrev}_${p.school.tid}`,
												])}
												title={p.school.region}
											>
												{p.school.abbrev}
											</a>
										),
										sortValue: p.school.abbrev,
										searchValue: `${p.school.abbrev} ${p.school.region}`,
									}
								: null,
							...(showChance
								? [
										p.draftChance === undefined
											? null
											: {
													value: `${draftPct(p.draftChance)}%`,
													sortValue: p.draftChance,
												},
									]
								: []),
						]
					: []),
				p.age,
				challengeNoRatings
					? null
					: p.ovrDraft === undefined
						? p.ovr
						: {
								// His ovr projected to the draft (college), as a pro
								// league lists a class at its draft's ratings so the
								// classes compare, with today's under it (Alex,
								// 2026-12-08), so the column stays as narrow as a
								// number and Pot stays on a phone's screen.
								value: (
									<div className="lh-sm">
										{p.ovrDraft}
										<div className="small text-body-secondary">({p.ovr})</div>
									</div>
								),
								sortValue: p.ovrDraft,
								searchValue: p.ovrDraft,
							},
				!challengeNoRatings ? p.pot : null,
			],
		};
	});

	const table = detailed
		? detailedTable({
				challengeNoRatings,
				collegeLevel,
				players,
				ratingKeys: ratingKeys ?? [],
				season,
				statsSeason,
			})
		: undefined;

	return (
		<>
			{detailed ? null : <h2>{season}</h2>}

			{fantasyDraft ? (
				<div className="mb-3 text-warning">
					You cannot import/export future draft classes during a fantasy draft
				</div>
			) : (
				<div className="d-flex flex-wrap gap-1 mb-3">
					<div className="btn-group me-auto">
						<button
							className="btn btn-light-bordered btn-xs"
							onClick={() => setShowImportForm((val) => !val)}
						>
							Import
						</button>
						<button
							className="btn btn-light-bordered btn-xs"
							disabled={status === "exporting" || status === "loading"}
							onClick={async () => {
								setStatus("exporting");

								const { filename, json } = await toWorker(
									"main",
									"exportDraftClass",
									{ season },
								);
								downloadFile(filename, json, "application/json");

								setStatus(undefined);
							}}
						>
							Export
						</button>
						{godMode ? (
							<button
								className="btn btn-outline-god-mode btn-xs"
								disabled={status === "exporting" || status === "loading"}
								onClick={async () => {
									const proceed = await confirm(
										"This will delete the existing draft class and replace it with a new one filled with randomly generated players. Are you sure you want to do that?",
										{
											okText: "Regenerate draft class",
										},
									);
									if (!proceed) {
										return;
									}

									setStatus("loading");

									await toWorker("main", "regenerateDraftClass", season);

									setStatus(undefined);
								}}
							>
								Regenerate
							</button>
						) : null}
					</div>
					{players.length > 1 ? (
						<a
							className="text-nowrap ms-auto"
							href={helpers.leagueUrl([
								"compare_players",
								players
									.slice(0, 5)
									.map((p) => `${p.pid}-${season}-r`)
									.join(","),
							])}
						>
							Compare top {Math.min(5, players.length)}{" "}
							{helpers.plural("prospect", players.length)}
						</a>
					) : null}
				</div>
			)}

			{showImportForm ? (
				<div>
					<p>
						To replace this draft class with players from a{" "}
						<a
							href={`https://${WEBSITE_ROOT}/manual/customization/draft-class/`}
							target="_blank"
						>
							custom draft class file
						</a>
						, select the file below.
					</p>
					<LeagueFileUpload
						disabled={status === "exporting"}
						includePlayersInBasicInfo
						onLoading={() => {
							setStatus("loading");
						}}
						onDone={async (output) => {
							if (output instanceof Error) {
								return;
							}

							await toWorker("main", "handleUploadedDraftClass", {
								uploadedFile: output.basicInfo,
								draftYear: season,
							});

							setShowImportForm(false);
							setStatus(undefined);
						}}
					/>
					<p />
				</div>
			) : null}

			{table ? (
				<DataTable
					cols={table.cols}
					defaultSort={[0, "asc"]}
					defaultStickyCols={2}
					name={`DraftScoutingYear:${collegeLevel ? "college" : "pro"}`}
					pagination
					rows={table.rows}
					superCols={table.superCols}
				/>
			) : (
				<DataTable
					cols={cols}
					defaultSort={[0, "asc"]}
					fluid
					name={`DraftScouting:${offset}`}
					rows={rows}
				/>
			)}
		</>
	);
};

// The yearly view's table: bio, school, draft, every rating and his college
// stats, in groups.
const detailedTable = ({
	challengeNoRatings,
	collegeLevel,
	players,
	ratingKeys,
	season,
	statsSeason,
}: {
	challengeNoRatings: boolean;
	collegeLevel: boolean;
	players: Prospect[];
	ratingKeys: readonly string[];
	season: number;
	statsSeason?: number;
}) => {
	const showDraft = players.some(
		(p) => p.draftChance !== undefined || p.pick !== undefined,
	);
	// Without the college level, a real player's college (text).
	const showCollegeName =
		!collegeLevel && players.some((p) => p.college && p.college !== "");

	const bioCols = [
		"#",
		"Name",
		"Pos",
		"Age",
		"Height",
		"Weight",
		"Country",
		...(showCollegeName ? ["College"] : []),
	];
	const collegeCols = collegeLevel ? ["College", "Conference", "Class"] : [];
	const starsCol: Col = {
		title: "Stars",
		desc: "Recruiting stars out of high school",
		sortSequence: ["desc", "asc"],
		sortType: "number",
	};
	const draftCols = showDraft ? ["%", "Pick"] : [];
	const ratingCols = [
		"Ovr",
		"Pot",
		...ratingKeys.map((key) => `rating:${key}`),
	];
	const statCols = collegeLevel ? STATS.map((stat) => `stat:${stat}`) : [];

	const overrides: Record<string, Partial<Col>> = {
		College: collegeLevel ? { title: "School" } : {},
		Conference: { title: "Conf" },
		"%": { title: "Odds", desc: "Chance he's in this draft" },
		Pick: {
			title: "Proj",
			desc: "Projected pick on your scouts' board",
			sortType: "number",
		},
		...(collegeLevel
			? { Ovr: { desc: "Overall rating now (projected on draft day)" } }
			: {}),
	};
	const cols = [
		...getCols(bioCols, overrides),
		...(collegeLevel ? [...getCols(collegeCols, overrides), starsCol] : []),
		...getCols([...draftCols, ...ratingCols, ...statCols], overrides),
	];

	const superCols: SuperCol[] = [
		{ title: "", colspan: bioCols.length },
		...(collegeLevel
			? [{ title: "College", colspan: collegeCols.length + 1 }]
			: []),
		...(showDraft ? [{ title: "Draft", colspan: draftCols.length }] : []),
		{ title: "Ratings", colspan: ratingCols.length },
		...(collegeLevel
			? [
					{
						title: `${statsSeason ?? season} Stats`,
						desc: "Per game at school, postseason included",
						colspan: statCols.length,
					},
				]
			: []),
	];

	const rows: DataTableRow<"player">[] = players.map((p) => {
		const wrappedName = wrappedPlayerNameLabels({
			pid: p.pid,
			collegeSideLink: collegeLevel,
			season,
			skills: p.skills,
			defaultWatch: p.watch,
			firstName: p.firstNameShort,
			firstNameShort: p.firstNameShort,
			lastName: p.lastName,
			neverShowCountry: true,
		});
		const born = p.born!;
		const stats = p.stats;

		return {
			key: p.pid,
			metadata: {
				type: "player",
				pid: p.pid,
				season,
				playoffs: "regularSeason",
			},
			data: [
				p.rank,
				wrappedName,
				p.pos,
				p.age,
				wrappedHeight(p.hgt!),
				wrappedWeight(p.weight!),
				{
					value: (
						<span className="text-nowrap">
							<CountryFlag className="me-1" country={born.loc} />
							{born.loc}
						</span>
					),
					sortValue: born.loc,
					searchValue: born.loc,
				},
				...(showCollegeName ? [p.college || null] : []),
				...(collegeLevel
					? [
							p.school
								? {
										value: (
											<a
												href={helpers.leagueUrl([
													"roster",
													`${p.school.abbrev}_${p.school.tid}`,
												])}
												title={p.school.region}
											>
												{p.school.abbrev}
											</a>
										),
										sortValue: p.school.abbrev,
										searchValue: `${p.school.abbrev} ${p.school.region}`,
									}
								: null,
							p.school?.conf
								? {
										value: (
											<a
												href={helpers.leagueUrl(
													collegeStandingsUrlParts("current", p.school.cid),
												)}
											>
												{p.school.conf}
											</a>
										),
										sortValue: p.school.conf,
										searchValue: p.school.conf,
									}
								: null,
							p.classLabel
								? { value: p.classLabel, sortValue: p.classYear ?? 0 }
								: null,
							p.stars
								? {
										value: <Stars stars={p.stars} />,
										sortValue: p.stars,
										searchValue: p.stars,
									}
								: null,
						]
					: []),
				...(showDraft
					? [
							p.draftChance === undefined
								? null
								: {
										value: `${draftPct(p.draftChance)}%`,
										sortValue: p.draftChance,
									},
							p.pick ?? null,
						]
					: []),
				challengeNoRatings
					? null
					: p.ovrDraft === undefined
						? p.ovr
						: {
								// Projected to the draft first, as in the columns
								// (Alex, 2026-12-08).
								value: (
									<span className="text-nowrap">
										{p.ovrDraft}{" "}
										<span className="text-body-secondary">({p.ovr})</span>
									</span>
								),
								sortValue: p.ovrDraft,
								searchValue: p.ovrDraft,
							},
				challengeNoRatings ? null : p.pot,
				...(p.ratingValues ?? []).map((value) =>
					challengeNoRatings ? null : value,
				),
				...(collegeLevel
					? STATS.map((stat) => {
							const value = stats?.[stat];
							return value === undefined
								? null
								: helpers.roundStat(value, stat);
						})
					: []),
			],
		};
	});

	return { cols, rows, superCols };
};

export default DraftClass;
