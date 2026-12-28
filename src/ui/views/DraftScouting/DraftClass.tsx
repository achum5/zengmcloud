import { useCallback, useState } from "react";
import { ProspectReportRow } from "../../components/ProspectReport.tsx";
import { HistoryCaret } from "../Player/ratingsHistoryRows.tsx";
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
import {
	DraftBoardButton,
	type useDraftBoard,
} from "../../components/DraftBoard.tsx";
import { LeagueFileUpload } from "../../components/LeagueFileUpload.tsx";
import { PlayerFaceEditButton } from "../../components/PlayerFaceEditButton.tsx";
import { collegeStandingsUrlParts, draftPct } from "../../../common/college.ts";
import { wrappedHeight } from "../../components/Height.tsx";
import { wrappedWeight } from "../../components/Weight.tsx";
import { CountryFlag } from "../../components/CountryFlag.tsx";
import type { Col, SuperCol } from "../../../common/types.ts";

type Prospect = View<"draftScouting">["players"][number];

// The college stat columns (per game, his season at school).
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
	board,
	challengeNoRatings,
	collegeLevel,
	fantasyDraft,
	godMode,
	players,
	ratingKeys,
	season,
	statsSeason,
}: {
	board: ReturnType<typeof useDraftBoard> | undefined;
	challengeNoRatings: boolean;
	collegeLevel: boolean;
	fantasyDraft: boolean;
	godMode: boolean;
	players: Prospect[];
	ratingKeys: readonly string[];
	season: number;
	statsSeason?: number;
}) => {
	const [showImportForm, setShowImportForm] = useState(false);
	const [status, setStatus] = useState<"exporting" | "loading" | undefined>();

	// The scouting reports opened under their rows.
	const [open, setOpen] = useState<ReadonlySet<number>>(() => new Set());
	const toggle = useCallback((pid: number) => {
		setOpen((old) => {
			const now = new Set(old);
			if (!now.delete(pid)) {
				now.add(pid);
			}
			return now;
		});
	}, []);

	const table = classTable({
		open,
		toggle,
		board,
		challengeNoRatings,
		collegeLevel,
		players,
		ratingKeys,
		season,
		statsSeason,
	});

	return (
		<>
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

									try {
										await toWorker("main", "regenerateDraftClass", season);
									} finally {
										setStatus(undefined);
									}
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
						includePlayersInBasicInfo="prospects"
						onLoading={() => {
							setStatus("loading");
						}}
						onDone={async (output) => {
							if (output instanceof Error) {
								return;
							}

							try {
								await toWorker("main", "handleUploadedDraftClass", {
									uploadedFile: output.basicInfo,
									draftYear: season,
								});

								setShowImportForm(false);
							} finally {
								setStatus(undefined);
							}
						}}
					/>
					<p />
				</div>
			) : null}

			<DataTable
				cols={table.cols}
				defaultSort={[0, "asc"]}
				defaultStickyCols={2}
				// (The columns moved 2026-12-09, Ovr/Pot up front: a new name
				// drops saved column orders and sorts, which go by position.)
				name={
					collegeLevel
						? "DraftScoutingOvrFirst:college"
						: "DraftScoutingOvrFirst:pro"
				}
				pagination
				rows={table.rows}
				superCols={table.superCols}
			/>
		</>
	);
};

// One class's table (Alex, 2026-12-08): bio, school, draft, every rating
// and his college stats, in groups.
const classTable = ({
	open,
	toggle,
	board,
	challengeNoRatings,
	collegeLevel,
	players,
	ratingKeys,
	season,
	statsSeason,
}: {
	open: ReadonlySet<number>;
	toggle: (pid: number) => void;
	board: ReturnType<typeof useDraftBoard> | undefined;
	challengeNoRatings: boolean;
	collegeLevel: boolean;
	players: Prospect[];
	ratingKeys: readonly string[];
	season: number;
	statsSeason?: number;
}) => {
	const showDraft = players.some(
		(p) => p.draftChance !== undefined || p.proj !== undefined,
	);
	// Without the college level, a real player's college (text).
	const showCollegeName =
		!collegeLevel && players.some((p) => p.college && p.college !== "");

	// Ovr and Pot right after Age, where they're seen without scrolling
	// (league mates, 2026-12-09), as on BBGM's Draft page.
	const bioCols = [
		"#",
		"Name",
		"Pos",
		"Age",
		"Ovr",
		"Pot",
		...(board ? [""] : []),
		"Height",
		"Weight",
		"Country",
		...(showCollegeName ? ["College"] : []),
	];
	const collegeCols = collegeLevel ? ["College", "Conference", "Class"] : [];
	const draftCols = showDraft ? ["%", "Pick"] : [];
	const ratingCols = ratingKeys.map((key) => `rating:${key}`);
	const statCols = collegeLevel ? STATS.map((stat) => `stat:${stat}`) : [];

	const overrides: Record<string, Partial<Col>> = {
		College: collegeLevel ? { title: "School" } : {},
		Conference: { title: "Conf" },
		"%": { title: "Odds", desc: "Chance he's in this draft" },
		Pick: {
			title: "Proj",
			desc: "Projected pick, as a mock draft: the players above him likely to go (50%+ odds) go first",
			sortType: "number",
		},
		Ovr: {
			desc: collegeLevel
				? "Your scouts' projected ovr on draft day (now)"
				: "Your scouts' projected ovr on draft day",
		},
	};
	const cols = [
		...getCols(bioCols, overrides),
		...getCols(collegeCols, overrides),
		...getCols([...draftCols, ...ratingCols, ...statCols], overrides),
	];

	const superCols: SuperCol[] = [
		{ title: "", colspan: bioCols.length },
		...(collegeLevel
			? [{ title: "College", colspan: collegeCols.length }]
			: []),
		...(showDraft ? [{ title: "Draft", colspan: draftCols.length }] : []),
		...(ratingCols.length > 0
			? [{ title: "Ratings", colspan: ratingCols.length }]
			: []),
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
			expanded: open.has(p.pid) ? <ProspectReportRow pid={p.pid} /> : undefined,
			data: [
				p.rank,
				{
					...wrappedName,
					value: (
						<div className="d-flex align-items-center">
							{collegeLevel ? (
								<button
									type="button"
									className="ratings-history-season"
									title="Scouting report"
									aria-label="Scouting report"
									aria-expanded={open.has(p.pid)}
									onClick={() => toggle(p.pid)}
								>
									<HistoryCaret open={open.has(p.pid)} />
								</button>
							) : null}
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
				p.age,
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
				...(board
					? [
							{
								value: <DraftBoardButton pid={p.pid} {...board} />,
								sortValue: undefined,
								searchValue: undefined,
							},
						]
					: []),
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
							p.proj
								? p.proj.pick > p.proj.lastPick
									? {
											value: (
												<span title="Undrafted">{`>${p.proj.lastPick}`}</span>
											),
											sortValue: p.proj.pick,
										}
									: p.proj.pick
								: null,
						]
					: []),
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
