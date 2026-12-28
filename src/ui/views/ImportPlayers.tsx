import {
	useCallback,
	useId,
	useMemo,
	useRef,
	useState,
	type ChangeEvent,
	type ComponentProps,
	type ReactNode,
} from "react";
import {
	PLAYER,
	PHASE,
	LEAGUE_DATABASE_VERSION,
} from "../../common/constants.ts";
import useTitleBar from "../hooks/useTitleBar.tsx";
import { helpers } from "../util/helpers.ts";
import { toWorker } from "../util/toWorker.ts";
import { getCols } from "../../common/getCols.ts";
import { useLocal } from "../util/local.ts";
import { DataTable } from "../components/DataTable/index.tsx";
import { MoreLinks } from "../components/MoreLinks.tsx";
import { wrappedPlayerNameLabels } from "../components/PlayerNameLabels.tsx";
import { orderBy } from "../../common/utils.ts";
import { useSelectedRows } from "../components/DataTable/useBulkSelectRows.ts";
import type {
	DataTableCell,
	DataTableRow,
} from "../components/DataTable/index.tsx";
import { CurrencyInputGroup } from "../components/CurrencyInputGroup.tsx";
import useLocalStorageState from "use-local-storage-state";
import { LeagueFileUpload } from "../components/LeagueFileUpload.tsx";
import { ActionButton } from "../components/ActionButton.tsx";
import { showNotification } from "../util/showNotification.ts";
import {
	getListedRatings,
	getListedSeasons,
	type PlayerList,
	PlayerListBuilder,
} from "../../common/playerList.ts";
import type { Player } from "../../common/types.ts";
import { keepAwake } from "../util/keepAwake.ts";
import { wrappedActionCell } from "../components/wrappedActionCell.ts";
import { Flag } from "../components/WatchBlock.tsx";

// How a player is to be imported. (He himself, and what's shown of him, is
// number `index` in the list of players.)
type Row = {
	key: number;
	index: number;
	contractAmount: string;
	contractExp: string;
	draftYear: string;
	season: number;
	seasonOffset: number;
	tid: number;
};

type Players = {
	list: PlayerList;
	leagueFileVersion: number | undefined;
	// Where the players themselves are
	source: { file: Blob } | { players: Player[] };
};

const METADATA: DataTableRow<"row">["metadata"] = {
	type: "row",
};

const cols = getCols(
	["#", "Name", "", "Pos", "Ovr", "Pot", "Age", "Team", "Contract", "Exp"],
	{
		Name: {
			width: "100%",
		},
		"": {
			width: "1%",
		},
	},
);

const getCells = ({
	changeRow,
	cloneRow,
	disableClone,
	i,
	list,
	row,
	showRatings,
	teamOptions,
}: {
	changeRow: (i: number, change: Partial<Row>) => void;
	cloneRow: (i: number, row: Row) => void;
	disableClone: boolean;
	i: number;
	list: PlayerList;
	row: Row;
	showRatings: boolean;
	teamOptions: ReactNode;
}): DataTableCell[] => {
	const {
		index,
		contractAmount,
		contractExp,
		draftYear,
		season,
		seasonOffset,
		tid,
	} = row;

	const ratings = getListedRatings(list, index, season - seasonOffset);
	const getAge = (ratingsSeason: number) =>
		ratingsSeason - list.bornYears[index]!;

	const onChange =
		(name: "contractAmount" | "contractExp" | "draftYear") =>
		(event: ChangeEvent<HTMLInputElement>) => {
			changeRow(i, { [name]: event.target.value });
		};

	return [
		i + 1,
		wrappedPlayerNameLabels({
			injury: list.injuries.get(index),
			skills: ratings.skills,
			firstName: list.firstNames[index]!,
			lastName: list.lastNames[index]!,
		}),
		{
			get value() {
				return (
					<button
						className="btn btn-secondary btn-sm"
						disabled={disableClone}
						onClick={() => {
							cloneRow(i, row);
						}}
					>
						Clone
					</button>
				);
			},
			searchValue: undefined,
			sortValue: undefined,
		},
		ratings.pos,
		showRatings ? ratings.ovr : null,
		showRatings ? ratings.pot : null,
		{
			get value() {
				return (
					<select
						className="form-select"
						onChange={(event) => {
							changeRow(i, { season: Number.parseInt(event.target.value) });
						}}
						style={{ minWidth: 60 }}
						value={season}
					>
						{getListedSeasons(list, index).map((ratingsSeason) => {
							const season = ratingsSeason + seasonOffset;
							return (
								<option key={season} value={season}>
									{getAge(ratingsSeason)}
								</option>
							);
						})}
					</select>
				);
			},
			searchValue: undefined,
			sortValue: ratings.found ? getAge(season - seasonOffset) : 0,
		},
		{
			get value() {
				return (
					<div className="d-flex" style={{ minWidth: 200 }}>
						<select
							className="form-select"
							onChange={(event) => {
								changeRow(i, { tid: Number.parseInt(event.target.value) });
							}}
							value={tid}
						>
							{teamOptions}
						</select>
						{tid === PLAYER.UNDRAFTED ? (
							<input
								type="text"
								className="form-control"
								onChange={onChange("draftYear")}
								style={{ width: 60 }}
								value={draftYear}
							/>
						) : null}
					</div>
				);
			},
			searchValue: undefined,
			sortValue: tid,
		},
		tid >= PLAYER.FREE_AGENT
			? {
					get value() {
						return (
							<CurrencyInputGroup displayUnit="M" style={{ minWidth: 180 }}>
								<input
									type="text"
									className="form-control"
									onChange={onChange("contractAmount")}
									value={contractAmount}
								/>
							</CurrencyInputGroup>
						);
					},
					searchValue: undefined,
					sortValue: contractAmount,
				}
			: wrappedActionCell(<div style={{ minWidth: 180 }} />),
		tid >= PLAYER.FREE_AGENT
			? {
					get value() {
						return (
							<input
								type="text"
								className="form-control"
								onChange={onChange("contractExp")}
								style={{ minWidth: 60 }}
								value={contractExp}
							/>
						);
					},
					searchValue: undefined,
					sortValue: Number.parseInt(contractExp),
				}
			: wrappedActionCell(<div style={{ minWidth: 60 }} />),
	];
};

// (On its own because of how often the percent changes.)
const ImportButton = ({
	progressID,
	...props
}: Omit<ComponentProps<typeof ActionButton>, "progress"> & {
	progressID: string;
}) => {
	const { leagueCreationPercent } = useLocal(["leagueCreationPercent"]);

	return (
		<ActionButton
			progress={
				leagueCreationPercent?.id === progressID
					? leagueCreationPercent.percent
					: undefined
			}
			{...props}
		/>
	);
};

export const ImportPlayersInner = ({ real }: { real: boolean }) => {
	const {
		challengeNoRatings,
		godMode,
		numWatchColors,
		phase,
		season: currentSeason,
		teamInfoCache,
	} = useLocal([
		"challengeNoRatings",
		"godMode",
		"numWatchColors",
		"phase",
		"season",
		"teamInfoCache",
	]);

	const [status, setStatus] = useState<
		undefined | "loading" | "loadingReal" | "importing" | "success"
	>();
	const [errorMessage, setErrorMessage] = useState<string | undefined>();
	const [players, setPlayers] = useState<Players | undefined>();
	const [importRows, setImportRows] = useState<Row[]>([]);
	const [includeStats, setIncludeStats] = useLocalStorageState(
		"importIncludeStats",
		{
			defaultValue: true,
		},
	);
	const [addToWatchList, setAddToWatchList] = useState(false);
	const [watchColor, setWatchColor] = useState(1);

	// In case numWatchColors was decreased since watchColor was set
	const actualWatchColor = Math.min(watchColor, numWatchColors);

	const selectedRows = useSelectedRows<"row">();

	const progressID = useId();
	const disableButtons = status !== undefined && status !== "success";

	const teamOptions = useMemo(() => {
		const teams = teamInfoCache
			.map((t, i) => ({
				tid: i,
				name: `${t.region} ${t.name}`,
				disabled: t.disabled,
			}))
			.filter((t) => !t.disabled);

		return [
			{
				tid: PLAYER.UNDRAFTED,
				name: "Draft Prospect",
			},
			{
				tid: PLAYER.FREE_AGENT,
				name: "Free Agent",
			},
			...orderBy(teams, ["name", "tid"]),
		].map(({ tid, name }) => {
			return (
				<option key={tid} value={tid}>
					{name}
				</option>
			);
		});
	}, [teamInfoCache]);

	const nextKey = useRef(0);
	const showPlayers = (players: Players, rows: Omit<Row, "key">[]) => {
		selectedRows.clear();
		setPlayers(players);
		setImportRows(rows.map((row, key) => ({ ...row, key })));
		nextKey.current = rows.length;
	};

	const changeRow = useCallback((i: number, change: Partial<Row>) => {
		setImportRows((rows) => rows.with(i, { ...rows[i]!, ...change }));
	}, []);

	const { setLike } = selectedRows;
	const cloneRow = useCallback(
		(i: number, row: Row) => {
			const key = nextKey.current;
			nextKey.current += 1;
			setImportRows((rows) => rows.toSpliced(i, 0, { ...row, key }));
			setLike(key, row.key);
		},
		[setLike],
	);

	// The cells are made when the table asks for them: a file can have 100,000s of players, and all their cells at once are more than a phone can hold
	const list = players?.list;
	const rows = useMemo(
		(): DataTableRow<"row">[] =>
			list
				? importRows.map((row, i) => ({
						key: row.key,
						metadata: METADATA,
						get data() {
							return getCells({
								changeRow,
								cloneRow,
								disableClone: disableButtons,
								i,
								list,
								row,
								showRatings: !challengeNoRatings,
								teamOptions,
							});
						},
					}))
				: [],
		[
			challengeNoRatings,
			changeRow,
			cloneRow,
			disableButtons,
			importRows,
			list,
			teamOptions,
		],
	);

	const links = (
		<MoreLinks
			type="importExport"
			page={real ? "import_players_real" : "import_players"}
		/>
	);

	if (!godMode) {
		return (
			<>
				{links}
				<p>
					You can only import players in{" "}
					<a href={helpers.leagueUrl(["god_mode"])}>God Mode</a>.
				</p>
			</>
		);
	}

	const draftYear = String(currentSeason + (phase >= PHASE.DRAFT ? 1 : 0));

	return (
		<>
			{links}

			{!real ? (
				<>
					<p>
						Upload an exported players file or a league file below. You will be
						able to select the specific players you want from that file before
						actually importing them.
					</p>

					<LeagueFileUpload
						disabled={disableButtons}
						includePlayersInBasicInfo="list"
						onLoading={() => {
							setStatus("loading");
						}}
						onDone={(output) => {
							setStatus(undefined);

							if (output instanceof Error) {
								return;
							}

							const { playerList: list, version } = output.basicInfo;
							if (!list) {
								throw new Error("Should never happen");
							}

							const newRows = list.seasons.map((season, index) => {
								const exportedTid = list.exportedTids.get(index);
								let tid =
									exportedTid !== undefined &&
									exportedTid < teamInfoCache.length &&
									!teamInfoCache[exportedTid]?.disabled
										? exportedTid
										: list.tids[index]!;
								if (
									tid < PLAYER.UNDRAFTED ||
									tid >= teamInfoCache.length ||
									(tid >= 0 && teamInfoCache[tid]!.disabled)
								) {
									tid = PLAYER.FREE_AGENT;
								}

								const contract = list.contracts.get(index);
								const seasonOffset = currentSeason - season;

								return {
									index,
									contractAmount: String(contract ? contract.amount / 1000 : 1),
									contractExp: String(
										(contract?.exp ?? season + 1) + seasonOffset,
									),
									draftYear,
									season: season + seasonOffset,
									seasonOffset,
									tid,
								};
							});

							showPlayers(
								{
									list,
									leagueFileVersion: version,
									source: { file: output.file },
								},
								newRows,
							);
						}}
					/>
				</>
			) : importRows.length === 0 ? (
				<ActionButton
					className="mb-3"
					disabled={disableButtons}
					onClick={async () => {
						setStatus("loadingReal");

						try {
							const realPlayers = await toWorker(
								"main",
								"importPlayersGetReal",
								undefined,
							);

							const builder = new PlayerListBuilder();
							const newRows = realPlayers.map((p, index) => {
								builder.add(p);

								// Rookie season, not draft prospect season, when possible
								const season = (p.ratings[1] ?? p.ratings[0]).season;

								const seasonOffset = currentSeason - season;

								return {
									index,
									contractAmount: String(p.contractDemand.amount / 1000),
									contractExp: String(p.contractDemand.exp),
									draftYear,
									season: season + seasonOffset,
									seasonOffset,
									tid: PLAYER.FREE_AGENT,
								};
							});

							showPlayers(
								{
									list: builder.done(),
									leagueFileVersion: LEAGUE_DATABASE_VERSION,
									source: { players: realPlayers },
								},
								newRows,
							);
						} catch (error) {
							showNotification({
								type: "error",
								text: error.message,
							});
						} finally {
							setStatus(undefined);
						}
					}}
					processing={status === "loadingReal"}
					processingText="Loading..."
					size="lg"
					variant="primary"
				>
					Load real players
				</ActionButton>
			) : null}

			{players && rows.length > 0 ? (
				<>
					<DataTable
						cols={cols}
						defaultSort={[0, "asc"]}
						defaultStickyCols={window.mobile ? 0 : 2}
						name="ImportPlayers"
						pagination
						rows={rows}
						controlledSelectedRows={selectedRows}
						alwaysShowBulkSelectRows
					/>

					<div className="form-check mt-3">
						<label className="form-check-label">
							<input
								className="form-check-input"
								onChange={() => {
									setIncludeStats((value) => !value);
								}}
								type="checkbox"
								checked={includeStats}
							/>
							Include stats
						</label>
					</div>
					<div className="form-check">
						<label className="form-check-label">
							<input
								className="form-check-input"
								onChange={() => {
									setAddToWatchList((value) => !value);
								}}
								type="checkbox"
								checked={addToWatchList}
							/>
							Add to watch list
							{numWatchColors === 1 ? (
								<Flag className="ms-1" watch={actualWatchColor} />
							) : null}
						</label>
						{numWatchColors > 1 ? (
							<Flag
								className="ms-1"
								onClick={() => {
									setWatchColor((actualWatchColor % numWatchColors) + 1);
								}}
								title="Cycle watch list"
								watch={actualWatchColor}
							/>
						) : null}
					</div>

					<ImportButton
						className="my-3"
						disabled={disableButtons || selectedRows.map.size === 0}
						onClick={async () => {
							setStatus("importing");
							setErrorMessage(undefined);

							try {
								const { leagueFileVersion, source } = players;
								const picked = importRows.filter((row) =>
									selectedRows.map.has(row.key),
								);
								await keepAwake(() =>
									toWorker("main", "importPlayers", {
										includeStats,
										leagueFileVersion,
										watch: addToWatchList ? actualWatchColor : 0,
										...("file" in source
											? {
													from: { file: source.file, progressID },
													players: picked,
												}
											: {
													players: picked.map(({ index, key, ...row }) => ({
														...row,
														p: source.players[index]!,
													})),
												}),
									}),
								);
								setStatus("success");
							} catch (error) {
								console.error(error);
								setErrorMessage(error.message);
								setStatus(undefined);
							}
						}}
						processing={status === "importing"}
						processingText="Importing"
						progressID={progressID}
						size="lg"
						variant="primary"
					>
						Import {selectedRows.map.size}{" "}
						{helpers.plural("player", selectedRows.map.size)}
					</ImportButton>

					{status === "success" ? (
						<div>
							<div className="alert alert-success d-inline-block mb-0">
								Successfully imported players!
							</div>
						</div>
					) : null}

					{errorMessage ? (
						<div>
							<div className="alert alert-danger d-inline-block mb-0">
								Error importing players: {errorMessage}
							</div>
						</div>
					) : null}
				</>
			) : null}
		</>
	);
};

const ImportPlayers = () => {
	useTitleBar({
		title: "Import Players",
	});

	return <ImportPlayersInner real={false} />;
};

export default ImportPlayers;
