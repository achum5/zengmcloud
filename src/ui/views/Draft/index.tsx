import { photoOf } from "../../../common/playerPhoto.ts";
import clsx from "clsx";
import { Fragment, useState } from "react";
import useTitleBar from "../../hooks/useTitleBar.tsx";
import { helpers } from "../../util/helpers.ts";
import { toWorker } from "../../util/toWorker.ts";
import { getCols } from "../../../common/getCols.ts";
import { useLocal } from "../../util/local.ts";
import { DataTable } from "../../components/DataTable/index.tsx";
import { MoreLinks } from "../../components/MoreLinks.tsx";
import type { View } from "../../../common/types.ts";
import {
	wrappedContractAmount,
	wrappedContractExp,
} from "../../components/contract.tsx";
import { wrappedPlayerNameLabels } from "../../components/PlayerNameLabels.tsx";
import { wrappedTeamAbbrevLink } from "../../components/TeamAbbrevLink.tsx";
import type { DataTableRow } from "../../components/DataTable/index.tsx";
import { arrayMove } from "@dnd-kit/sortable";
import { groupByUnique } from "../../../common/utils.ts";
import { StickyDraftInfo } from "./StickyDraftInfo.tsx";
import {
	DraftBoard,
	DraftBoardButton,
	useDraftBoard,
} from "../../components/DraftBoard.tsx";
import { useKeepsLeagueMoving } from "../../util/whoMay.ts";
import { DraftWalkButton } from "../../components/DraftWalkButton.tsx";
import { DraftNight } from "./DraftNight.tsx";
import { DraftRoom } from "./DraftRoom.tsx";
import { wrappedDraftAbbrev } from "../../components/DraftAbbrev.tsx";
import { confirm } from "../../util/confirm.tsx";
import { getCol } from "../../../common/getCol.ts";
import { PHASE } from "../../../common/constants.ts";
import { getNumericStat } from "../../../common/statValue.ts";

const DRAFT_BAR_HEIGHT = 82;

type DraftedRow = View<"draft">["drafted"][number];

// Placeholder rows for remaining draft picks have pid -1
type RemainingPick = Extract<DraftedRow, { pid: -1 }>;
type DraftedPlayer = Exclude<DraftedRow, RemainingPick>;

const isDraftedPlayer = (p: DraftedRow): p is DraftedPlayer => p.pid >= 0;
const isRemainingPick = (p: DraftedRow): p is RemainingPick => p.pid < 0;

const Draft = ({
	challengeNoDraftPicks,
	draftBoard,
	drafted,
	expansionDraftFilteredTeamsMessage,
	fantasyDraft,
	night,
	stats,
	teamsByTid,
	undrafted,
	userNextPickYear,
}: View<"draft">) => {
	const {
		challengeNoRatings,
		draftType,
		godMode,
		phase,
		season,
		mpOnlyWatches,
		spectator,
		teamInfoCache,
		userTid,
		userTids,
		mpSyncActive,
		draftTrades,
	} = useLocal([
		"challengeNoRatings",
		"draftType",
		"godMode",
		"phase",
		"season",
		"mpOnlyWatches",
		"spectator",
		"teamInfoCache",
		"userTid",
		"userTids",
		"mpSyncActive",
		"draftTrades",
	]);
	const runsDraft = useKeepsLeagueMoving();
	const shownBoard = useDraftBoard(draftBoard);
	const expansionDraft = phase === PHASE.EXPANSION_DRAFT;

	const [drafting, setDrafting] = useState(false);
	// The pick being made for a team by whoever runs the draft.
	const [pickFor, setPickFor] = useState<number>();

	const [editDraftOrder, setEditDraftOrder] = useState(false);
	const [sortedDpids, setSortedDpids] = useState<number[] | undefined>(
		undefined,
	);
	const [prevDrafted, setPrevDrafted] = useState(drafted);

	if (drafted !== prevDrafted) {
		setSortedDpids(undefined);
		setPrevDrafted(drafted);
	}

	// Use the result of drag and drop to sort drafted players and picks, before the "official" order comes back as props
	let draftedSorted: DraftedRow[];
	if (sortedDpids !== undefined) {
		const draftedPlayers = drafted.filter(isDraftedPlayer);
		const remainingPicksUnsorted = drafted.filter(isRemainingPick);
		const remainingPicksByDpid = groupByUnique(
			remainingPicksUnsorted,
			(p) => p.draft.dpid,
		);
		draftedSorted = [
			// Drafted players always at top
			...draftedPlayers,

			// Then draft picks follow
			...sortedDpids.flatMap((dpid, i) => {
				const row = remainingPicksByDpid[dpid];
				const dpToTakeOrderFrom = remainingPicksUnsorted[i]?.draft;
				if (!row || !dpToTakeOrderFrom) {
					return [];
				}

				return [
					{
						...row,
						draft: {
							...row.draft,

							// Need to manually update round/pick for instant feedback rather than waiting for the server to update, because otherwise all this sortedDpids stuff is useless because the sort of the DataTable overrides it
							round: dpToTakeOrderFrom.round,
							pick: dpToTakeOrderFrom.pick,
							skipped: dpToTakeOrderFrom.skipped,
						},
					},
				];
			}),
		];
	} else {
		draftedSorted = drafted;
	}

	const remainingPicks = draftedSorted.filter(isRemainingPick);
	const nextPick = remainingPicks[0];
	const pickingFor =
		pickFor === undefined
			? undefined
			: remainingPicks.find(
					({ draft }) =>
						draft.dpid === pickFor &&
						(draft.skipped || draft === nextPick!.draft),
				);

	// A draft pick cannot be taken back, and these buttons sit two per row in a
	// long list of them - on a phone the wrong one is a thumb's width away. So
	// say who is about to be picked and make it deliberate.
	const draftUser = async (pid: number, simToNextUserPick = false) => {
		const p = undrafted.find((p2) => p2.pid === pid);
		if (p) {
			const ratings = challengeNoRatings
				? ""
				: `, ${p.ratings.ovr} ovr / ${p.ratings.pot} pot`;
			const forTeam = pickingFor
				? ` for the ${teamInfoCache[pickingFor.draft.tid]?.region} ${teamInfoCache[pickingFor.draft.tid]?.name}`
				: "";
			const proceed = await confirm(
				`Draft ${p.firstName} ${p.lastName} (${p.ratings.pos}, ${p.age}${ratings})${forTeam}?`,
				{
					okText: simToNextUserPick ? "Draft and sim" : "Draft",
				},
			);
			if (!proceed) {
				return;
			}
		}

		setDrafting(true);
		try {
			if (pickingFor) {
				setPickFor(undefined);
				await toWorker("main", "draftPickFor", {
					dpid: pickingFor.draft.dpid,
					pid,
				});
			} else {
				await toWorker("main", "draftUser", pid);
			}
		} finally {
			setDrafting(false);
		}

		if (simToNextUserPick) {
			await toWorker("playMenu", "untilYourNextPick", undefined);
		}
	};

	useTitleBar({
		title: fantasyDraft
			? "Fantasy Draft"
			: expansionDraft
				? "Expansion Draft"
				: "Draft",
	});
	// In a synced league each person drafts only for the team THEIR device
	// manages, not any user team (multi-team mode's default). The worker enforces
	// this too; here it drives the Draft buttons and pick highlighting.
	const myTids = mpSyncActive ? [userTid] : userTids;
	const myTurn =
		pickingFor !== undefined ||
		(night?.held === undefined &&
			remainingPicks.some(
				(p) =>
					(p === nextPick || p.draft.skipped) && myTids.includes(p.draft.tid),
			));

	const mayEditDraftOrder = godMode || (night !== undefined && runsDraft);
	const canEditDraftOrder = mayEditDraftOrder && remainingPicks.length > 0;

	const sortableRows = editDraftOrder && canEditDraftOrder;

	const colsUndrafted = getCols(
		["#", "Name", "Pos", "Age", "Ovr", "Pot", "Draft"],
		{
			Name: {
				width: "100%",
			},
		},
	);

	if (fantasyDraft || expansionDraft) {
		colsUndrafted.splice(
			6,
			0,
			...getCols(["Contract", "Exp", ...stats.map((stat) => `stat:${stat}`)]),
		);
	}

	if (expansionDraft) {
		colsUndrafted.splice(3, 0, ...getCols(["Team"]));
	}

	const rowsUndrafted: DataTableRow<"player">[] = undrafted.map((p) => {
		const data: DataTableRow["data"] = [
			p.rank,
			wrappedPlayerNameLabels({
				pid: p.pid,
				injury: p.injury,
				skills: p.ratings.skills,
				defaultWatch: p.watch,
				firstName: p.firstName,
				firstNameShort: p.firstNameShort,
				lastName: p.lastName,
			}),
			p.ratings.pos,
			p.age,
			!challengeNoRatings ? p.ratings.ovr : null,
			!challengeNoRatings ? p.ratings.pot : null,
			spectator && !pickingFor
				? null
				: {
						value: (
							<div
								className="btn-group"
								style={{
									display: "flex",
								}}
							>
								<button
									className="btn btn-xs btn-primary"
									disabled={!myTurn || drafting}
									onClick={() => draftUser(p.pid)}
									style={mpSyncActive ? { flex: 1 } : undefined}
									title="Draft player"
								>
									Draft
								</button>
								{/* Synced: the room's ready-up moves the draft on, not this page. */}
								{draftBoard ? (
									<DraftBoardButton pid={p.pid} {...shownBoard} />
								) : null}
								{mpSyncActive ? null : (
									<button
										className="btn btn-xs btn-light-bordered"
										disabled={!myTurn || drafting}
										onClick={() => draftUser(p.pid, true)}
										title="Draft player and sim to your next pick or end of draft"
									>
										and sim
									</button>
								)}
							</div>
						),
						searchValue: undefined,
						sortValue: undefined,
					},
		];

		if (fantasyDraft || expansionDraft) {
			data.splice(
				6,
				0,
				wrappedContractAmount(p),
				wrappedContractExp(p),
				...stats.map((stat) => helpers.roundStat(p.stats[stat], stat)),
			);
		}

		if (expansionDraft) {
			data.splice(
				3,
				0,
				wrappedTeamAbbrevLink({ tid: p.tid, abbrev: p.abbrev }),
			);
		}

		return {
			key: p.pid,
			metadata: {
				type: "player",
				pid: p.pid,
				season,
				playoffs: "regularSeason",
			},
			data,
		};
	});

	const colsDrafted = getCols(["Pick", "Team"]).concat(
		colsUndrafted.slice(1, -1),
	);

	if (expansionDraft) {
		colsDrafted.splice(4, 1);
		colsDrafted.splice(2, 0, getCol("From"));
	}

	const rowsDrafted: DataTableRow<"player">[] = draftedSorted.map((p) => {
		// Team before the draft, for fantasy/expansion drafts
		const prevAbbrev = isDraftedPlayer(p) ? p.prevAbbrev : undefined;
		const prevTid = isDraftedPlayer(p) ? p.prevTid : undefined;

		const pickLabel = `${p.draft.round}-${p.draft.pick}`;
		const data: DataTableRow["data"] = [
			// (His pick to watch again - see DraftHistory.)
			isDraftedPlayer(p) &&
			__SPORT === "basketball" &&
			!fantasyDraft &&
			!expansionDraft &&
			p.draft.round >= 1 &&
			!photoOf(p.imgURL)
				? {
						value: (
							<>
								{pickLabel}
								<DraftWalkButton
									pid={p.pid}
									name={`${p.firstName} ${p.lastName}`}
								/>
							</>
						),
						searchValue: pickLabel,
						sortValue: pickLabel,
					}
				: pickLabel,
			wrappedDraftAbbrev(
				{
					originalTid: p.draft.originalTid,
					tid: p.draft.tid,
					originalT: teamsByTid[p.draft.originalTid],
					t: teamsByTid[p.draft.tid],
				},
				teamInfoCache,
			),
			isDraftedPlayer(p)
				? wrappedPlayerNameLabels({
						pid: p.pid,
						injury: p.injury,
						skills: p.ratings.skills,
						defaultWatch: p.watch,
						firstName: p.firstName,
						firstNameShort: p.firstNameShort,
						lastName: p.lastName,
					})
				: {
						value: (
							<>
								{mpSyncActive ? null : (
									<button
										className="btn btn-xs btn-light-bordered"
										disabled={drafting}
										onClick={async () => {
											if (!spectator) {
												let numUserPicksBefore = 0;
												for (const p2 of draftedSorted) {
													if (p2.draft.dpid === p.draft.dpid) {
														break;
													}

													if (
														p2.pid === -1 &&
														userTids.includes(p2.draft.tid)
													) {
														numUserPicksBefore += 1;
													}
												}

												if (numUserPicksBefore > 0) {
													const proceed = await confirm(
														`Your ${helpers.plural(
															"team controls",
															userTids.length,
															"teams control",
														)} ${numUserPicksBefore} ${helpers.plural(
															"pick",
															numUserPicksBefore,
														)} before this one. The AI will make ${helpers.plural(
															"that draft pick",
															numUserPicksBefore,
															"those draft picks",
														)} for you if you choose to sim to this pick.`,
														{
															okText: `Let AI Make My ${helpers.plural(
																"Pick",
																numUserPicksBefore,
															)}`,
															cancelText: "Cancel",
														},
													);

													if (!proceed) {
														return;
													}
												}
											}

											await toWorker("actions", "untilPick", p.draft.dpid);
										}}
									>
										Sim to pick
									</button>
								)}
								{p.draft.skipped ? (
									<span className="text-warning me-2">Skipped</span>
								) : null}
								{p.draft.skipped && night && runsDraft ? (
									<button
										className="btn btn-xs btn-light-bordered me-2"
										disabled={drafting}
										onClick={() =>
											setPickFor(
												pickFor === p.draft.dpid ? undefined : p.draft.dpid,
											)
										}
									>
										{pickFor === p.draft.dpid
											? "Cancel"
											: `Pick for ${teamInfoCache[p.draft.tid]?.abbrev}`}
									</button>
								) : null}
								{!fantasyDraft &&
								!expansionDraft &&
								!spectator &&
								(!night || draftTrades) ? (
									userTid === p.draft.tid ? (
										<button
											className={clsx(
												"btn btn-xs btn-light-bordered",
												!mpSyncActive && "ms-2",
											)}
											disabled={drafting}
											onClick={async () => {
												await toWorker("actions", "addToTradingBlock", {
													dpids: [p.draft.dpid],
												});
											}}
										>
											Trade away pick
										</button>
									) : (
										<button
											className={clsx(
												"btn btn-xs btn-light-bordered",
												!mpSyncActive && "ms-2",
											)}
											disabled={drafting}
											onClick={async () => {
												await toWorker("actions", "tradeFor", {
													dpid: p.draft.dpid,
													tid: p.draft.tid,
												});
											}}
										>
											Trade for pick
										</button>
									)
								) : null}
							</>
						),
						searchValue: undefined,
						sortValue: undefined,
					},
			isDraftedPlayer(p) ? p.ratings.pos : null,
			isDraftedPlayer(p) ? p.age : null,
			isDraftedPlayer(p) && !challengeNoRatings ? p.ratings.ovr : null,
			isDraftedPlayer(p) && !challengeNoRatings ? p.ratings.pot : null,
		];

		if (fantasyDraft || expansionDraft) {
			data.splice(
				7,
				0,
				...(isDraftedPlayer(p)
					? [wrappedContractAmount(p), p.contract.exp]
					: [null, null]),
				...stats.map((stat) => {
					// stats can be undefined for drafted players with no stats this season
					const value = isDraftedPlayer(p)
						? getNumericStat(p.stats?.[stat])
						: undefined;
					return value !== undefined ? helpers.roundStat(value, stat) : null;
				}),
			);
		}

		if (expansionDraft) {
			data.splice(
				2,
				0,
				wrappedTeamAbbrevLink({ tid: prevTid, abbrev: prevAbbrev }),
			);
		}

		return {
			// Drafted players may not have a dpid
			key: p.draft.dpid ?? `pid-${p.pid}`,
			metadata: isDraftedPlayer(p)
				? {
						type: "player",
						pid: p.pid,
						season,
						playoffs: "regularSeason",
					}
				: undefined,
			data,
			classNames: {
				"table-info":
					myTids.includes(p.draft.tid) ||
					(prevTid !== undefined && myTids.includes(prevTid)),
			},
		};
	});
	const buttonClasses = clsx("btn", "btn-primary", "btn-xs", {
		"d-sm-none": !(fantasyDraft || expansionDraft),
		"d-xl-none": fantasyDraft || expansionDraft,
	});
	const wrapperClasses = clsx("row");
	const colClass =
		fantasyDraft || expansionDraft ? "col-12 col-xl-6" : "col-sm-6";
	const undraftedColClasses = clsx(colClass);
	const draftedColClasses = clsx(colClass);

	const messages = [];
	if (remainingPicks.length > 0) {
		if (challengeNoDraftPicks && !fantasyDraft && !expansionDraft) {
			messages.push(
				<div>
					<p className="alert alert-danger d-inline-block">
						<b>Challenge Mode:</b> Your team does not get any draft picks unless
						you acquire them in a trade.
					</p>
				</div>,
			);
		}
		if (spectator && !mpOnlyWatches) {
			messages.push(
				<div>
					<p className="alert alert-danger d-inline-block">
						In spectator mode you can't make draft picks, you can only watch the
						draft.
					</p>
				</div>,
			);
		}
		if (expansionDraftFilteredTeamsMessage) {
			messages.push(
				<div>
					<p className="alert alert-warning d-inline-block">
						{expansionDraftFilteredTeamsMessage}
					</p>
				</div>,
			);
		}
		if (mayEditDraftOrder) {
			messages.push(
				<div className="mb-3">
					<button
						className={clsx(
							"btn",
							night ? "btn-light-bordered btn-sm" : "btn-god-mode",
						)}
						onClick={() => {
							setEditDraftOrder((value) => !value);
						}}
					>
						{editDraftOrder ? "Done editing order" : "Edit draft order"}
					</button>
				</div>,
			);
		}
	} else {
		messages.push(
			<p>
				<span className="alert alert-success d-inline-block mb-0">
					The draft is over!
				</span>
			</p>,
		);
		if (fantasyDraft || expansionDraft) {
			messages.push(
				<p>
					<span className="alert alert-warning d-inline-block mb-0">
						Draft results from {fantasyDraft ? "fantasy" : "expansion"} drafts
						are only temporarily viewable. When you navigate away from this page
						or proceed to the next phase of the game, you cannot come back to
						this page.
					</span>
				</p>,
			);
		}
	}

	return (
		<>
			<MoreLinks type="draft" page="draft" draftType={draftType} />
			<StickyDraftInfo
				challengeNoRatings={challengeNoRatings}
				drafted={draftedSorted}
				night={
					night && nextPick ? (
						<DraftNight
							night={night}
							anyMade={draftedSorted.some(isDraftedPlayer)}
							onClockAbbrev={teamInfoCache[nextPick.draft.tid]?.abbrev}
							picking={pickingFor !== undefined}
							setPicking={(picking) => {
								setPickFor(picking ? nextPick.draft.dpid : undefined);
							}}
						/>
					) : undefined
				}
				season={season}
				spectator={spectator}
				userNextPickYear={userNextPickYear}
				userTids={myTids}
			/>
			{!fantasyDraft && !expansionDraft ? (
				<DraftRoom
					drafted={draftedSorted}
					myTids={myTids}
					userTids={userTids}
				/>
			) : null}
			{messages.length > 0 ? (
				<div>
					{messages.map((message, i) => (
						<Fragment key={i}>{message}</Fragment>
					))}
				</div>
			) : null}

			{undrafted.length > 1 ? (
				<div className="mb-3">
					<a
						href={helpers.leagueUrl([
							"compare_players",
							undrafted
								.slice(0, 5)
								.map((p) => `${p.pid}-${season}-r`)
								.join(","),
						])}
					>
						Compare top {Math.min(5, undrafted.length)} remaining{" "}
						{helpers.plural("prospect", undrafted.length)}
					</a>
				</div>
			) : null}

			<DraftBoard
				{...shownBoard}
				challengeNoRatings={challengeNoRatings}
				season={season}
				rankable={undrafted.map((p) => ({ ...p, draftYear: p.draft.year }))}
			/>

			<div className={wrapperClasses}>
				<div
					className={undraftedColClasses}
					id="table-undrafted"
					style={{
						scrollMarginTop: DRAFT_BAR_HEIGHT,
					}}
				>
					<h2>
						Undrafted Players
						<span className="float-end">
							<button
								type="button"
								className={buttonClasses}
								onClick={() => {
									const target = document.getElementById("table-draft-results");
									if (target) {
										target.scrollIntoView(true);
									}
								}}
							>
								View Drafted
							</button>
						</span>
					</h2>

					<DataTable
						cols={colsUndrafted}
						defaultSort={[0, "asc"]}
						defaultStickyCols={window.mobile ? 1 : 2}
						fluid
						name="Draft:Undrafted"
						pagination={rowsDrafted.length > 100}
						rows={rowsUndrafted}
					/>
				</div>
				<div
					className={draftedColClasses}
					id="table-draft-results"
					style={{
						scrollMarginTop: DRAFT_BAR_HEIGHT,
					}}
				>
					<h2>
						Draft Results
						<span className="float-end">
							<button
								type="button"
								className={buttonClasses}
								onClick={() => {
									const target = document.getElementById("table-undrafted");
									if (target) {
										target.scrollIntoView(true);
									}
								}}
							>
								View Undrafted
							</button>
						</span>
					</h2>

					<DataTable
						cols={colsDrafted}
						defaultSort={[0, "asc"]}
						defaultStickyCols={window.mobile ? 1 : 2}
						fluid
						name="Draft:Drafted"
						pagination={rowsDrafted.length > 100}
						rows={rowsDrafted}
						sortableRows={
							sortableRows
								? {
										disableRow: (index) => {
											const row = draftedSorted[index];
											return row !== undefined && isDraftedPlayer(row);
										},
										onChange: async ({ oldIndex, newIndex }) => {
											if (oldIndex === newIndex) {
												return;
											}
											const numDraftedPlayers =
												draftedSorted.length - remainingPicks.length;
											const dpids = remainingPicks.map((row) => row.draft.dpid);
											const newSortedDpids = arrayMove(
												dpids,
												oldIndex - numDraftedPlayers,
												newIndex - numDraftedPlayers,
											);
											setSortedDpids(newSortedDpids);
											await toWorker(
												"main",
												"reorderDraftDrag",
												newSortedDpids,
											);
										},
										onSwap: async (index1, index2) => {
											const numDraftedPlayers =
												draftedSorted.length - remainingPicks.length;
											const i1 = index1 - numDraftedPlayers;
											const i2 = index2 - numDraftedPlayers;
											const pick1 = remainingPicks[i1];
											const pick2 = remainingPicks[i2];
											if (!pick1 || !pick2) {
												return;
											}
											const newSortedDpids = remainingPicks.map(
												(row) => row.draft.dpid,
											);
											newSortedDpids[i1] = pick2.draft.dpid;
											newSortedDpids[i2] = pick1.draft.dpid;
											setSortedDpids(newSortedDpids);
											await toWorker(
												"main",
												"reorderDraftDrag",
												newSortedDpids,
											);
										},
									}
								: undefined
						}
					/>
				</div>
			</div>
		</>
	);
};

export default Draft;
