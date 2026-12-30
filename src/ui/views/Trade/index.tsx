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
import type { TradeTeams, View } from "../../../common/types.ts";
import clsx from "clsx";
import { SaveTrade } from "../../components/SaveTrade.tsx";
import { showUndoNotification } from "../../components/UndoNotification.tsx";
import { getTradeBlockedReason } from "../../../common/transactionPhases.ts";
import { TradeBlockedText } from "../../components/TradeNotAllowed.tsx";

export type HandleToggle = (
	userOrOther: "other" | "user",
	playerOrPick: "pick" | "player",
	includeOrExclude: "include" | "exclude",
	id: number,
) => Promise<void>;

type TradeIds = Record<
	`${"user" | "other"}-${"pids" | "dpids"}${"" | "-excluded"}`,
	number[]
>;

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
		forceTrade: false,
		message: null as string | null,
		prevTeams: undefined as TradeTeams | undefined,
	});

	// What's been checked and unchecked, shown right away: the worker works out what it does to the trade, and till it has, this is ahead of props.
	const [asked, setAsked] = useState<TradeIds | undefined>();
	const lastAsk = useRef(0);
	const ids: TradeIds = asked ?? {
		"user-pids": props.userPids,
		"user-pids-excluded": props.userPidsExcluded,
		"user-dpids": props.userDpids,
		"user-dpids-excluded": props.userDpidsExcluded,
		"other-pids": props.otherPids,
		"other-pids-excluded": props.otherPidsExcluded,
		"other-dpids": props.otherDpids,
		"other-dpids-excluded": props.otherDpidsExcluded,
	};

	const rosterShown = <T extends { pid: number }>(
		roster: T[],
		side: "other" | "user",
	) =>
		asked
			? roster.map((p) => ({
					...p,
					included: asked[`${side}-pids`].includes(p.pid),
					excluded: asked[`${side}-pids-excluded`].includes(p.pid),
				}))
			: roster;
	const picksShown = <T extends { dpid: number }>(
		picks: T[],
		side: "other" | "user",
	) =>
		asked
			? picks.map((dp) => ({
					...dp,
					included: asked[`${side}-dpids`].includes(dp.dpid),
					excluded: asked[`${side}-dpids-excluded`].includes(dp.dpid),
				}))
			: picks;

	const askTrade = async (change: Partial<TradeIds>) => {
		const newIds = { ...ids, ...change };
		const ask = lastAsk.current + 1;
		lastAsk.current = ask;
		setAsked(newIds);

		const teams: TradeTeams = [
			{
				tid: userTid,
				pids: newIds["user-pids"],
				pidsExcluded: newIds["user-pids-excluded"],
				dpids: newIds["user-dpids"],
				dpidsExcluded: newIds["user-dpids-excluded"],
			},
			{
				tid: props.otherTid,
				pids: newIds["other-pids"],
				pidsExcluded: newIds["other-pids-excluded"],
				dpids: newIds["other-dpids"],
				dpidsExcluded: newIds["other-dpids-excluded"],
			},
		];
		try {
			await toWorker("main", "updateTrade", teams);
		} finally {
			// (Props have it now.)
			if (lastAsk.current === ask) {
				setAsked(undefined);
			}
		}
	};

	const handleChangeAsset: HandleToggle = async (
		userOrOther: "other" | "user",
		playerOrPick: "pick" | "player",
		includeOrExclude: "include" | "exclude",
		id: number,
	) => {
		setState((prevState) => ({
			...prevState,
			accepted: false,
			message: null,
			prevTeams: undefined,
		}));
		const idType = playerOrPick === "player" ? "pids" : "dpids";
		const excluded = includeOrExclude === "exclude" ? "-excluded" : "";
		const key = `${userOrOther}-${idType}${excluded}` as keyof TradeIds;

		await askTrade({
			[key]: ids[key].includes(id)
				? ids[key].filter((currId) => currId !== id)
				: [...ids[key], id],
		});
	};

	const handleBulk = async (
		type: "check" | "clear" | "checkUntouchable",
		userOrOther: "other" | "user",
		playerOrPick: "pick" | "player",
		draftRoundOnly?: number,
	) => {
		const idType = playerOrPick === "player" ? "pids" : "dpids";
		const key = `${userOrOther}-${idType}-excluded` as keyof TradeIds;

		let newIds: number[];
		if (type === "clear") {
			newIds = [];
		} else if (type === "checkUntouchable") {
			// Add the user's untouchable players to the excluded set (union - keep
			// any players already excluded).
			newIds = Array.from(new Set([...ids[key], ...props.userUntouchablePids]));
		} else if (playerOrPick === "player") {
			const players = userOrOther === "other" ? otherRoster : userRoster;
			newIds = players.map((p) => p.pid);
		} else {
			let picks = userOrOther === "other" ? otherPicks : userPicks;
			if (draftRoundOnly !== undefined) {
				picks = picks.filter((dp) => dp.round === draftRoundOnly);
			}
			newIds = Array.from(
				new Set([...ids[key], ...picks.map((dp) => dp.dpid)]),
			);
		}

		await askTrade({ [key]: newIds });
	};

	const handleChangeTeam = async (tid: number) => {
		setState((prevState) => ({
			...prevState,
			accepted: false,
			message: null,
			prevTeams: undefined,
		}));

		const teams: TradeTeams = [
			{
				tid: userTid,
				pids: props.userPids,
				pidsExcluded: props.userPidsExcluded,
				dpids: props.userDpids,
				dpidsExcluded: props.userDpidsExcluded,
			},
			{
				tid,
				pids: [],
				pidsExcluded: [],
				dpids: [],
				dpidsExcluded: [],
			},
		];

		await toWorker("main", "createTrade", teams);
	};

	const handleClickAsk = async () => {
		let newPrevTeams = [
			{
				tid: userTid,
				pids: props.userPids,
				pidsExcluded: props.userPidsExcluded,
				dpids: props.userDpids,
				dpidsExcluded: props.userDpidsExcluded,
			},
			{
				tid: props.otherTid,
				pids: props.otherPids,
				pidsExcluded: props.otherPidsExcluded,
				dpids: props.otherDpids,
				dpidsExcluded: props.otherDpidsExcluded,
			},
		] as TradeTeams | undefined;

		setState((prevState) => ({
			...prevState,
			accepted: false,
			asking: true,
			message: null,
			prevTeams: undefined,
		}));

		let result;
		try {
			result = await toWorker("main", "tradeCounterOffer", undefined);
		} catch (error) {
			setState((prevState) => ({ ...prevState, asking: false }));
			showNotification({
				type: "error",
				text: error.message,
			});
			return;
		}

		const { changed, message } = result;

		if (!changed) {
			newPrevTeams = undefined;
		}

		setState((prevState) => ({
			...prevState,
			asking: false,
			message,
			prevTeams: newPrevTeams,
		}));
	};

	const handleClickClear = async (type: TradeClearType) => {
		setState((prevState) => ({
			...prevState,
			accepted: false,
			message: null,
			prevTeams: undefined,
		}));
		await toWorker("main", "clearTrade", type);
	};

	const handleClickForceTrade = () => {
		setState((prevState) => ({
			...prevState,
			forceTrade: !prevState.forceTrade,
		}));
	};

	const {
		lost,
		multiTeamMode,
		numDraftRounds,
		otherPicks,
		otherRoster,
		otherTid,
		otl,
		summary,
		stats,
		teams,
		tied,
		userPicks,
		userRoster,
		userTeamName,
		won,
		userDpids,
		userPids,
		otherDpids,
		otherPids,
		resetMessage,
	} = props;

	const handleClickPropose = async () => {
		// A trade with another human GM's team (a league mate's, or another of
		// yours in multi-team mode) is settled between the two GMs, not by the
		// AI: it goes through once this GM says theirs accepted it (and it's
		// legal - trade.propose). A league's own server asks theirs.
		if (humanPartner && !mpSyncServer) {
			const proceed = await confirm(
				`Did the ${otherTeamName} GM accept this trade offer?`,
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
							numPicks={userDpids.length}
							numPlayers={userPids.length}
						/>{" "}
						for{" "}
						<TradeSideText
							boldNothing
							numPicks={otherDpids.length}
							numPlayers={otherPids.length}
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
		userTid,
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
		"userTid",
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

	const numAssets =
		summary.teams[0].picks.length +
		summary.teams[0].trade.length +
		summary.teams[1].picks.length +
		summary.teams[1].trade.length;

	const otherTeamIndex = teams.findIndex((t) => t.tid === otherTid);

	const otherTeam = teams[otherTeamIndex];
	const otherTeamName = otherTeam
		? `${otherTeam.region} ${otherTeam.name}`
		: "Other team";
	const teamNames = [otherTeamName, userTeamName] as [string, string];

	// Another human GM's team: no AI to ask, the deal is made fair for both
	// teams (trade.makeItWorkTrade) and their GM accepts it.
	const humanPartner = userTids.includes(otherTid);

	return (
		<>
			<div className="row">
				<div className="col-md-9">
					<div className="d-flex mb-2 align-items-center">
						<div className="btn-group">
							<button
								className="btn btn-light-bordered btn-xs"
								disabled={otherTeamIndex <= 0}
								onClick={() => {
									handleChangeTeam(teams[otherTeamIndex - 1]!.tid);
								}}
								title="Previous"
							>
								<span className="glyphicon glyphicon-menu-left" />
							</button>
							<button
								className="btn btn-light-bordered btn-xs"
								disabled={otherTeamIndex >= teams.length - 1}
								onClick={() => {
									handleChangeTeam(teams[otherTeamIndex + 1]!.tid);
								}}
								title="Next"
							>
								<span className="glyphicon glyphicon-menu-right" />
							</button>
						</div>
						<select
							className="float-start form-select select-team mx-2 flex-shrink-1"
							aria-label="Trading partner"
							value={otherTid}
							onChange={(event) => {
								handleChangeTeam(Number.parseInt(event.currentTarget.value));
							}}
						>
							{teams.map((t) => (
								<option key={t.tid} value={t.tid}>
									{t.region} {t.name}
								</option>
							))}
						</select>
						<div className="text-nowrap me-2">
							{won}-{lost}
							{otl > 0 ? <>-{otl}</> : null}
							{tied > 0 ? <>-{tied}</> : null}
						</div>
						<SaveTrade
							className="ms-auto"
							tradeTeams={[
								{
									pids: userPids,
									dpids: userDpids,
									tid: userTid,
								},
								{
									pids: otherPids,
									dpids: otherDpids,
									tid: otherTid,
								},
							]}
						/>
					</div>
					<AssetList
						challengeNoRatings={challengeNoRatings}
						handleBulk={handleBulk}
						handleToggle={handleChangeAsset}
						numDraftRounds={numDraftRounds}
						picks={picksShown(otherPicks, "other")}
						roster={rosterShown(otherRoster, "other")}
						stats={stats}
						userOrOther="other"
					/>

					<h2 className="mt-3">{userTeamName}</h2>
					<AssetList
						challengeNoRatings={challengeNoRatings}
						handleBulk={handleBulk}
						handleToggle={handleChangeAsset}
						hasUntouchables={props.userUntouchablePids.length > 0}
						numDraftRounds={numDraftRounds}
						picks={picksShown(userPicks, "user")}
						roster={rosterShown(userRoster, "user")}
						stats={stats}
						userOrOther="user"
					/>
				</div>
				<div className="col-md-3">
					<div className="trade-affix">
						<Summary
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
														await toWorker(
															"main",
															"updateTrade",
															state.prevTeams,
														);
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
											forceTrade={state.forceTrade}
											handleClickAsk={handleClickAsk}
											handleClickClear={handleClickClear}
											handleClickForceTrade={handleClickForceTrade}
											handleClickPropose={handleClickPropose}
											humanPartner={humanPartner}
											numAssets={numAssets}
											teamNames={teamNames}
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
