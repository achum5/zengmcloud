import useTitleBar from "../hooks/useTitleBar.tsx";
import type { View } from "../../common/types.ts";
import { toWorker } from "../util/toWorker.ts";
import { useLocal } from "../util/local.ts";
import { useState } from "react";
import { ActionButton } from "../components/ActionButton.tsx";
import useTradeOffersSwitch from "../hooks/useTradeOffersSwitch.tsx";
import { TradeNotAllowed } from "../components/TradeNotAllowed.tsx";
import { TradeSummaryOffers } from "../components/TradeOffers/TradeSummaryOffers.tsx";
import { getTradeBlockedReason } from "../../common/transactionPhases.ts";

const tidsOf = ({
	teams,
}: Pick<View<"tradeProposals">["ai"]["offers"][number], "teams">) =>
	teams.map(({ tid }) => tid).join();

// What GMs have offered each other, where a league's server passes that on.
const GmOffers = ({
	layout,
	offers,
	title,
}: {
	layout: "table" | "list";
	offers: View<"tradeProposals">["gmOffers"];
	title: string;
}) => {
	const { mpOnlyWatches } = useLocal(["mpOnlyWatches"]);
	return offers.length > 0 ? (
		<>
			<h2>{title}</h2>
			<TradeSummaryOffers
				layout={layout}
				offers={offers}
				onRemove={
					mpOnlyWatches
						? undefined
						: ({ hash }) => {
								void toWorker("main", "dropTradeOffer", hash);
							}
				}
			/>
		</>
	) : null;
};

const TradeProposals = ({
	ai: { offers, seed },
	gmOffers,
}: View<"tradeProposals">) => {
	const {
		challengeNoTrades,
		draftTrades,
		mpSyncServer,
		gameOver,
		otherTeamsWantToHire,
		phase,
		mpPart,
		spectator,
		tradesAfterDeadline,
	} = useLocal([
		"challengeNoTrades",
		"draftTrades",
		"mpSyncServer",
		"gameOver",
		"otherTeamsWantToHire",
		"phase",
		"mpPart",
		"spectator",
		"tradesAfterDeadline",
	]);

	const [removedTids, setRemovedTids] = useState<string[]>([]);

	// Without this, we'd still see the old removedTids even after 10 games are played and there are new offers
	const [prevSeed, setPrevSeed] = useState(seed);
	if (seed !== prevSeed) {
		setRemovedTids([]);
		setPrevSeed(seed);
	}

	useTitleBar({ title: "Trade Proposals" });

	const [refreshing, setRefreshing] = useState(false);

	const tradeOffersSwitch = useTradeOffersSwitch();

	const tradeBlockedReason = getTradeBlockedReason({
		challengeNoTrades,
		draftTrades: draftTrades || !mpSyncServer,
		gameOver,
		otherTeamsWantToHire,
		phase,
		// (An assistant GM has all of it to see.)
		spectator: spectator && !mpPart?.team,
		tradesAfterDeadline,
	});
	if (tradeBlockedReason) {
		return <TradeNotAllowed reason={tradeBlockedReason} />;
	}

	const filteredOffers = tradeOffersSwitch.shown(
		offers.filter((offer) => !removedTids.includes(tidsOf(offer))),
	);

	const gmOffersToYou = gmOffers.filter((offer) => !offer.yours);
	const yourOffers = gmOffers.filter((offer) => offer.yours);

	return (
		<>
			<GmOffers
				layout={tradeOffersSwitch.value}
				offers={gmOffersToYou}
				title="From other GMs"
			/>
			<GmOffers
				layout={tradeOffersSwitch.value}
				offers={yourOffers}
				title="Your offers"
			/>
			{gmOffers.length > 0 ? <h2>From AI teams</h2> : null}
			<p>
				These are trade proposals from up to 5 AI teams. New teams will appear
				here every 10 games.
			</p>
			<ActionButton
				onClick={async () => {
					setRefreshing(true);
					await toWorker("main", "incrementTradeProposalsSeed", undefined);
					setRefreshing(false);
				}}
				processing={refreshing}
				processingText="Loading"
				variant="secondary"
			>
				Refresh trade proposals
			</ActionButton>
			<div className="d-flex align-items-center justify-content-end gap-3">
				{tradeOffersSwitch.capToggle}
				{tradeOffersSwitch.toggle}
			</div>
			<TradeSummaryOffers
				layout={tradeOffersSwitch.value}
				offers={filteredOffers}
				onRemove={(offer) => {
					setRemovedTids((prevTids) => [...prevTids, tidsOf(offer)]);
				}}
			/>
		</>
	);
};

export default TradeProposals;
