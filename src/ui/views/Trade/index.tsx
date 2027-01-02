import { useState, useRef, useEffect, useCallback } from "react";
import useTitleBar from "../../hooks/useTitleBar.tsx";
import { helpers } from "../../util/helpers.ts";
import { showNotification } from "../../util/showNotification.ts";
import { toWorker } from "../../util/toWorker.ts";
import { confirm } from "../../util/confirm.tsx";
import { useLocal } from "../../util/local.ts";
import AssetList from "./AssetList.tsx";
import Buttons from "./Buttons.tsx";
import type { TradeClearType } from "./Buttons.tsx";
import Summary from "./Summary.tsx";
import type { TradeTeam, TradeTeams, View } from "../../../common/types.ts";
import {
	destinationOf,
	isMultiTeam,
	MAX_TRADE_TEAMS,
} from "../../../common/tradeSides.ts";
import { formatList } from "../../../common/formatList.ts";
import clsx from "clsx";
import { SaveTrade } from "../../components/SaveTrade.tsx";
import { showUndoNotification } from "../../components/UndoNotification.tsx";
import { getTradeBlockedReason } from "../../../common/transactionPhases.ts";
import { TradeBlockedText } from "../../components/TradeNotAllowed.tsx";

export type HandleToggle = (
	tid: number,
	playerOrPick: "pick" | "player",
	includeOrExclude: "include" | "exclude",
	id: number,
) => Promise<void>;

export type HandleSend = (
	fromTid: number,
	playerOrPick: "pick" | "player",
	id: number,
	toTid: number,
) => Promise<void>;

const asTradeTeams = (teams: TradeTeam[]): TradeTeams => {
	const [user, other, ...others] = teams;
	return [user!, other!, ...others];
};

type Pieces = Record<"pids" | "dpids", number[]>;
const NOTHING: Pieces = { pids: [], dpids: [] };
type PutIn = { help: Pieces; fit: Pieces; teams: number[] };
const NOTHING_PUT: PutIn = { help: NOTHING, fit: NOTHING, teams: [] };

// What is in the second of them and not in the first
const newPieces = (before: TradeTeams, after: TradeTeams): Pieces => {
	const added = (piece: "pids" | "dpids") =>
		after.flatMap((t, i) =>
			t[piece].filter((id) => !before[i]?.[piece].includes(id)),
		);
	return { pids: added("pids"), dpids: added("dpids") };
};
const newTeams = (before: TradeTeams, after: TradeTeams) =>
	after
		.map(({ tid }) => tid)
		.filter((tid) => !before.some((t) => t.tid === tid));
const plus = (a: Pieces, b: Pieces): Pieces => ({
	pids: [...a.pids, ...b.pids],
	dpids: [...a.dpids, ...b.dpids],
});

const emptyTeam = (tid: number): TradeTeam => ({
	tid,
	pids: [],
	pidsExcluded: [],
	dpids: [],
	dpidsExcluded: [],
});

// Another team in the place of one, with the pieces that went to it.
const replaceTeam = (
	teams: TradeTeam[],
	side: number,
	tid: number,
): TradeTeam[] => {
	const oldTid = teams[side]!.tid;
	const moved = (to: Record<number, number>) =>
		Object.fromEntries(
			Object.entries(to).map(([id, toTid]) => [
				id,
				toTid === oldTid ? tid : toTid,
			]),
		);
	return teams.map((t, i) => {
		if (i === side) {
			return emptyTeam(tid);
		}
		return t.to
			? { ...t, to: { pids: moved(t.to.pids), dpids: moved(t.to.dpids) } }
			: t;
	});
};

const TradeSideText = ({
	boldNothing,
	numPicks,
	numPlayers,
}: {
	boldNothing?: boolean;
	numPicks: number;
	numPlayers: number;
}) => {
	if (numPlayers === 0 && numPicks === 0) {
		if (boldNothing) {
			return <b className="text-danger">nothing</b>;
		}
		return "nothing";
	}

	if (numPlayers === 0) {
		return `${numPicks} ${helpers.plural("pick", numPicks)}`;
	}

	if (numPicks === 0) {
		return `${numPlayers} ${helpers.plural("player", numPlayers)}`;
	}

	return `${numPlayers} ${helpers.plural("player", numPlayers)} and ${numPicks} ${helpers.plural("pick", numPicks)}`;
};

const Trade = (props: View<"trade">) => {
	const [state, setState] = useState({
		accepted: false,
		asking: false,
		fitting: false,
		forceTrade: false,
		message: null as string | null,
		prevTeams: undefined as TradeTeams | undefined,
	});

	const {
		inTrade,
		multiTeamMode,
		numDraftRounds,
		otherTeams,
		summary,
		stats,
		resetMessage,
	} = props;

	// What's been checked and unchecked, shown right away: the worker works out what it does to the trade, and till it has, this is ahead of props.
	const [asked, setAsked] = useState<TradeTeams | undefined>();
	const lastAsk = useRef(0);

	// What the buttons put in this trade, not the user: taken out again, it is ruled out, so the next click doesn't bring it back. And what of it was to fit the salary cap, which the next click for that works out again, and the teams that brought in.
	const putIn = useRef<PutIn>(NOTHING_PUT);

	// The trade as it stands, the user's team first
	const tradeTeams =
		asked ??
		asTradeTeams(
			inTrade.map(({ tid, pids, pidsExcluded, dpids, dpidsExcluded, to }) => ({
				tid,
				pids,
				pidsExcluded,
				dpids,
				dpidsExcluded,
				to,
			})),
		);

	const rosterShown = (side: number) => {
		const { roster } = inTrade[side]!;
		const t = asked?.[side];
		return t
			? roster.map((p) => ({
					...p,
					included: t.pids.includes(p.pid),
					excluded: t.pidsExcluded.includes(p.pid),
				}))
			: roster;
	};
	const picksShown = (side: number) => {
		const { picks } = inTrade[side]!;
		const t = asked?.[side];
		return t
			? picks.map((dp) => ({
					...dp,
					included: t.dpids.includes(dp.dpid),
					excluded: t.dpidsExcluded.includes(dp.dpid),
				}))
			: picks;
	};

	const askTrade = async (
		tid: number,
		change: (t: TradeTeam) => Partial<TradeTeam>,
	) => {
		const teams = asTradeTeams(
			tradeTeams.map((t) => (t.tid === tid ? { ...t, ...change(t) } : t)),
		);
		const ask = lastAsk.current + 1;
		lastAsk.current = ask;
		setAsked(teams);

		try {
			await toWorker("main", "updateTrade", teams);
		} finally {
			// (Props have it now.)
			if (lastAsk.current === ask) {
				setAsked(undefined);
			}
		}
	};

	const resetMessages = () => {
		setState((prevState) => ({
			...prevState,
			accepted: false,
			message: null,
			prevTeams: undefined,
		}));
	};

	const handleChangeAsset: HandleToggle = async (
		tid,
		playerOrPick,
		includeOrExclude,
		id,
	) => {
		resetMessages();
		const piece = playerOrPick === "player" ? "pids" : "dpids";
		const pieceExcluded = `${piece}Excluded` as const;
		const without = (ids: readonly number[]) =>
			ids.filter((currId) => currId !== id);

		await askTrade(tid, (t) => {
			const included = t[piece].includes(id);
			const excluded = t[pieceExcluded].includes(id);
			if (includeOrExclude === "exclude") {
				// (Ruled out, it's out of the trade too.)
				return excluded
					? { [pieceExcluded]: without(t[pieceExcluded]) }
					: {
							[piece]: without(t[piece]),
							[pieceExcluded]: [...t[pieceExcluded], id],
						};
			}

			if (included) {
				return {
					[piece]: without(t[piece]),
					...(putIn.current.help[piece].includes(id) && !excluded
						? { [pieceExcluded]: [...t[pieceExcluded], id] }
						: undefined),
				};
			}

			// The user's own choice now
			for (const by of ["help", "fit"] as const) {
				putIn.current[by] = {
					...putIn.current[by],
					[piece]: without(putIn.current[by][piece]),
				};
			}
			return { [piece]: [...t[piece], id] };
		});
	};

	const handleSend: HandleSend = async (fromTid, playerOrPick, id, toTid) => {
		resetMessages();
		const idType = playerOrPick === "player" ? "pids" : "dpids";
		await askTrade(fromTid, ({ to = { pids: {}, dpids: {} } }) => ({
			to: { ...to, [idType]: { ...to[idType], [id]: toTid } },
		}));
	};

	const handleBulk = async (
		type: "check" | "clear" | "checkUntouchable",
		tid: number,
		playerOrPick: "pick" | "player",
		draftRoundOnly?: number,
	) => {
		const key = playerOrPick === "player" ? "pidsExcluded" : "dpidsExcluded";

		await askTrade(tid, (t) => {
			let newIds: number[];
			if (type === "clear") {
				newIds = [];
			} else if (type === "checkUntouchable") {
				// Add the user's untouchable players to the excluded set (union - keep
				// any players already excluded).
				newIds = Array.from(new Set([...t[key], ...props.userUntouchablePids]));
			} else {
				const { picks, roster } = inTrade.find((row) => row.tid === tid)!;
				newIds =
					playerOrPick === "player"
						? roster.map((p) => p.pid)
						: Array.from(
								new Set([
									...t[key],
									...picks
										.filter(
											(dp) =>
												draftRoundOnly === undefined ||
												dp.round === draftRoundOnly,
										)
										.map((dp) => dp.dpid),
								]),
							);
			}
			return { [key]: newIds };
		});
	};

	// Another team in the place of one in the trade, one more, or one less. Any turned down for it isn't brought into it again.
	const handleChangeTeams = async (
		teams: TradeTeam[],
		turnedDown: number[] = [],
	) => {
		resetMessages();
		const still = (tid: number) =>
			[tradeTeams, teams].every((x) => x.some((t) => t.tid === tid));
		putIn.current = {
			...putIn.current,
			teams: putIn.current.teams.filter(still),
		};
		await toWorker("main", "changeTradeTeams", {
			teams: asTradeTeams(teams),
			turnedDown,
		});
	};

	// A team that was brought in to fit the salary cap goes with what it was to get for it
	const withoutTeam = (side: number): TradeTeam[] => {
		const { tid } = tradeTeams[side]!;
		const { fit, teams } = putIn.current;
		return tradeTeams
			.filter((t) => t.tid !== tid)
			.map((t) => {
				const stays = (piece: "pids" | "dpids") =>
					t[piece].filter(
						(id) =>
							!teams.includes(tid) ||
							!fit[piece].includes(id) ||
							destinationOf(tradeTeams, t, piece, id) !== tid,
					);
				return { ...t, pids: stays("pids"), dpids: stays("dpids") };
			});
	};

	// Either button that puts pieces in
	const handleClickHelp = async (type: "asking" | "fitting") => {
		const before = tradeTeams;

		setState((prevState) => ({
			...prevState,
			accepted: false,
			[type]: true,
			message: null,
			prevTeams: undefined,
		}));

		let result;
		try {
			result =
				type === "asking"
					? await toWorker("main", "tradeCounterOffer", undefined)
					: await toWorker("main", "fitTradeCap", {
							...putIn.current.fit,
							tids: putIn.current.teams,
						});
		} catch (error) {
			setState((prevState) => ({ ...prevState, [type]: false }));
			showNotification({
				type: "error",
				text: error.message,
			});
			return;
		}

		const { message, teams } = result;

		if (teams) {
			const added = newPieces(before, teams);
			putIn.current = {
				help: plus(putIn.current.help, added),
				fit:
					type === "fitting"
						? plus(putIn.current.fit, added)
						: putIn.current.fit,
				teams: [...putIn.current.teams, ...newTeams(before, teams)],
			};
		}

		setState((prevState) => ({
			...prevState,
			[type]: false,
			message,
			prevTeams: teams ? before : undefined,
		}));
	};

	const handleClickClear = async (type: TradeClearType) => {
		resetMessages();
		if (type === "all" || type === "keepUntradeable") {
			putIn.current = NOTHING_PUT;
		}
		await toWorker("main", "clearTrade", type);
	};

	const handleClickForceTrade = () => {
		setState((prevState) => ({
			...prevState,
			forceTrade: !prevState.forceTrade,
		}));
	};

	const handleClickPropose = async () => {
		// A trade with another human GM's team (a league mate's, or another of
		// yours in multi-team mode) is settled between the GMs, not by the
		// AI: it goes through once this GM says theirs accepted it (and it's
		// legal - trade.propose). A league's own server asks theirs.
		if (people.length > 0 && !mpSyncServer) {
			const proceed = await confirm(
				`Did the ${formatList(people.map((t) => t.name))} ${helpers.plural("GM", people.length)} accept this trade offer?`,
				{
					okText: "Yes",
					cancelText: "No",
				},
			);
			if (!proceed) {
				return;
			}
		}

		const { accepted, message, undoKey } = await toWorker(
			"main",
			"proposeTrade",
			state.forceTrade,
		);

		setState((prevState) => ({
			...prevState,
			accepted,
			message,
			prevTeams: undefined,
		}));

		if (undoKey !== undefined) {
			showUndoNotification({
				actionName: "trade",
				undoKey,
				title: (
					<>
						You traded{" "}
						<TradeSideText
							numPicks={summary.teams[0].picks.length}
							numPlayers={summary.teams[0].trade.length}
						/>{" "}
						for{" "}
						<TradeSideText
							boldNothing
							numPicks={summary.teams[0].gets.picks.length}
							numPlayers={summary.teams[0].gets.trade.length}
						/>
					</>
				),
			});
		}
	};

	useTitleBar({
		title: "Trade",
	});

	if (resetMessage && state.message !== null) {
		setState((state) => ({
			...state,
			message: null,
		}));
	}

	const {
		challengeNoRatings,
		challengeNoTrades,
		draftTrades,
		gameOver,
		mpSyncServer,
		otherTeamsWantToHire,
		phase,
		spectator,
		tradesAfterDeadline,
		userTids,
	} = useLocal([
		"challengeNoRatings",
		"challengeNoTrades",
		"draftTrades",
		"gameOver",
		"mpSyncServer",
		"otherTeamsWantToHire",
		"phase",
		"spectator",
		"tradesAfterDeadline",
		"userTids",
	]);

	const summaryText = useRef<HTMLDivElement>(null);
	const summaryControls = useRef<HTMLDivElement>(null);

	const updateSummaryHeight = useCallback(() => {
		if (summaryControls.current && summaryText.current) {
			// Keep in sync with .trade-affix
			if (window.matchMedia("(min-width:768px)").matches) {
				// 60 for top navbar, 24 for spacing between asset list and trade controls
				let newHeight =
					window.innerHeight - 60 - 24 - summaryControls.current.clientHeight;

				// Multi team menu
				if (userTids.length > 1) {
					newHeight -= 40;
				}
				summaryText.current.style.maxHeight = `${newHeight}px`;
			} else if (summaryText.current.style.maxHeight !== "") {
				summaryText.current.style.removeProperty("max-height");
			}
		}
	}, [userTids]);

	// Run every render, in case it changes
	useEffect(() => {
		updateSummaryHeight();
	}, undefined);

	useEffect(() => {
		window.addEventListener("optimizedResize", updateSummaryHeight);
		return () => {
			window.removeEventListener("optimizedResize", updateSummaryHeight);
		};
	}, [updateSummaryHeight]);

	const tradeBlockedReason = getTradeBlockedReason({
		challengeNoTrades,
		draftTrades: draftTrades || !mpSyncServer,
		gameOver,
		otherTeamsWantToHire,
		phase,
		spectator,
		tradesAfterDeadline,
	});

	const numAssets = summary.teams.reduce(
		(sum, t) => sum + t.picks.length + t.trade.length,
		0,
	);

	const [user, ...others] = inTrade;
	const multiTeam = isMultiTeam(inTrade);

	// Other human GMs' teams: no AI to ask, the deal is made fair for them
	// (trade.makeItWorkTrade) and their GMs accept it.
	const people = others.filter((t) => userTids.includes(t.tid));

	// Who could come into it
	const notInTrade = otherTeams.filter(
		(t) => !inTrade.some(({ tid }) => tid === t.tid),
	);

	return (
		<>
			<div className="row">
				<div className="col-md-9">
					{others.map((t, i) => {
						const side = i + 1;
						const options = otherTeams.filter(
							({ tid }) =>
								tid === t.tid || notInTrade.some((row) => row.tid === tid),
						);
						const index = options.findIndex(({ tid }) => tid === t.tid);
						const changeTeam = (tid: number) =>
							handleChangeTeams(
								replaceTeam(tradeTeams, side, tid),
								putIn.current.teams.includes(t.tid) ? [t.tid] : [],
							);
						return (
							<div key={side} className={i > 0 ? "mt-3" : undefined}>
								<div className="d-flex mb-2 align-items-center">
									<div className="btn-group">
										<button
											className="btn btn-light-bordered btn-xs"
											disabled={index <= 0}
											onClick={() => {
												changeTeam(options[index - 1]!.tid);
											}}
											title="Previous"
										>
											<span className="glyphicon glyphicon-menu-left" />
										</button>
										<button
											className="btn btn-light-bordered btn-xs"
											disabled={index >= options.length - 1}
											onClick={() => {
												changeTeam(options[index + 1]!.tid);
											}}
											title="Next"
										>
											<span className="glyphicon glyphicon-menu-right" />
										</button>
									</div>
									<select
										className="float-start form-select select-team mx-2 flex-shrink-1"
										aria-label="Trading partner"
										value={t.tid}
										onChange={(event) => {
											changeTeam(Number.parseInt(event.currentTarget.value));
										}}
									>
										{options.map((t) => (
											<option key={t.tid} value={t.tid}>
												{t.region} {t.name}
											</option>
										))}
									</select>
									<div className="text-nowrap me-2">
										{t.won}-{t.lost}
										{t.otl > 0 ? <>-{t.otl}</> : null}
										{t.tied > 0 ? <>-{t.tied}</> : null}
									</div>
									<div className="ms-auto d-flex align-items-center gap-2">
										{i === 0 ? <SaveTrade tradeTeams={tradeTeams} /> : null}
										{multiTeam ? (
											<button
												className="btn btn-light-bordered btn-xs"
												onClick={() => {
													handleChangeTeams(withoutTeam(side), [t.tid]);
												}}
											>
												Remove
											</button>
										) : null}
									</div>
								</div>
								<AssetList
									challengeNoRatings={challengeNoRatings}
									handleBulk={handleBulk}
									handleToggle={handleChangeAsset}
									numDraftRounds={numDraftRounds}
									picks={picksShown(side)}
									roster={rosterShown(side)}
									side={side}
									stats={stats}
									tid={t.tid}
								/>
							</div>
						);
					})}

					{inTrade.length < MAX_TRADE_TEAMS && notInTrade[0] ? (
						<button
							className="btn btn-light-bordered mt-2"
							onClick={() => {
								handleChangeTeams([
									...tradeTeams,
									emptyTeam(notInTrade[0]!.tid),
								]);
							}}
						>
							Add team
						</button>
					) : null}

					<h2 className="mt-3">{user!.name}</h2>
					<AssetList
						challengeNoRatings={challengeNoRatings}
						handleBulk={handleBulk}
						handleToggle={handleChangeAsset}
						hasUntouchables={props.userUntouchablePids.length > 0}
						numDraftRounds={numDraftRounds}
						picks={picksShown(0)}
						roster={rosterShown(0)}
						side={0}
						stats={stats}
						tid={user!.tid}
					/>
				</div>
				<div className="col-md-3">
					<div className="trade-affix">
						<Summary
							handleSend={handleSend}
							handleToggle={handleChangeAsset}
							ref={summaryText}
							prevTeams={state.prevTeams}
							summary={summary}
						/>

						<div ref={summaryControls}>
							{summary.warning ? (
								<div className="alert alert-danger mb-0">
									<strong>Warning!</strong> {summary.warning}
								</div>
							) : null}
							{state.message ? (
								<div
									className={clsx(
										"alert mb-0",
										state.accepted ? "alert-success" : "alert-info",
										{
											"mt-2": summary.warning,
										},
									)}
								>
									{state.message}
									{state.prevTeams ? (
										<div className="mt-1 text-end">
											<button
												className="btn btn-secondary btn-sm"
												onClick={async () => {
													if (state.prevTeams) {
														await toWorker("main", "changeTradeTeams", {
															teams: state.prevTeams,
															turnedDown: newTeams(state.prevTeams, tradeTeams),
														});
														setState((prevState) => ({
															...prevState,
															message: null,
															prevTeams: undefined,
														}));
													}
												}}
											>
												Undo
											</button>
										</div>
									) : null}
								</div>
							) : null}

							<div
								className={clsx({
									"trade-extra-margin-bottom": multiTeamMode,
									"mt-3": summary.warning || state.message,
								})}
							>
								{tradeBlockedReason === undefined ? (
									<div className="text-center">
										<Buttons
											asking={state.asking}
											enablePropose={summary.enablePropose}
											fitting={state.fitting}
											forceTrade={state.forceTrade}
											handleClickAsk={() => handleClickHelp("asking")}
											handleClickClear={handleClickClear}
											handleClickFit={() => handleClickHelp("fitting")}
											handleClickForceTrade={handleClickForceTrade}
											handleClickPropose={handleClickPropose}
											multiTeam={multiTeam}
											numAssets={numAssets}
											onlyPeople={people.length === others.length}
											otherName={multiTeam ? "Other teams" : others[0]!.name}
											overCap={summary.overCap}
											userName={user!.name}
										/>
									</div>
								) : (
									<p className="alert alert-danger">
										<TradeBlockedText reason={tradeBlockedReason} />
									</p>
								)}
							</div>
						</div>
					</div>
				</div>
			</div>
		</>
	);
};

export default Trade;
