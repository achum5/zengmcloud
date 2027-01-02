import clsx from "clsx";
import { isMultiTeam } from "../../../common/tradeSides.ts";
import { toWorker } from "../../util/toWorker.ts";
import { useLocal } from "../../util/local.ts";
import { SummaryTeam } from "../../views/Trade/Summary.tsx";
import { Offer, type OfferType } from "./Offer.tsx";
import { OfferTable } from "./OfferTable.tsx";
import { pickScore, playerScore } from "./scores.ts";

const handleNegotiate = async ({ teams }: Pick<OfferType, "teams">) => {
	await toWorker("actions", "tradeFor", { teams });
};

const getSearchSortValues = (
	players: OfferType["players"],
	picks: OfferType["picks"],
) => {
	return {
		searchValue: `${players
			.map((p) => `${p.firstName} ${p.lastName} ${p.ratings.pos}`)
			.join(" ")} ${picks.map((pick) => pick.desc).join(" ")}`,
		sortValue: playerScore(players) + pickScore(picks),
	};
};

const missingFor = ({ missing }: Pick<OfferType, "missing">, tid: number) =>
	missing?.filter(({ toTid }) => toTid === tid);

// Offers where both sides of the trade are shown as a trade summary, like on the Saved Trades and Trade Proposals pages
export const TradeSummaryOffers = <
	// hash is for saved trades and GMs' offers, where there can be multiple trades with the same team
	SummaryOffer extends OfferType & { hash?: string },
>({
	layout,
	offers,
	onRemove,
}: {
	layout: "table" | "list";
	offers: SummaryOffer[];
	onRemove?: (offer: SummaryOffer) => void;
}) => {
	const { challengeNoRatings, salaryCap, salaryCapType } = useLocal([
		"challengeNoRatings",
		"salaryCap",
		"salaryCapType",
	]);

	if (layout === "table") {
		return (
			<OfferTable
				assetCols={[
					{
						title: "You receive",
						sortSequence: ["desc", "asc"],
						sortType: "number",
					},
					{
						title: "You trade away",
						sortSequence: ["desc", "asc"],
						sortType: "number",
					},
				]}
				getAssetColContents={(offer) => {
					// (What you get and give up: with more than two teams, all that
					// the others get.)
					const [user, ...others] = offer.summary.teams;
					const [userSide, ...otherSides] = offer.sides;
					const side = (t: OfferType["summary"]["teams"][number]) => (
						<SummaryTeam
							hideFinanceInfo
							hideTeamOvr
							missingAssets={missingFor(offer, t.tid)}
							showInlinePlayerInfo
							summary={offer.summary}
							t={t}
						/>
					);
					return [
						{
							value: side(user),
							...getSearchSortValues(
								otherSides.flatMap(({ players }) => players),
								otherSides.flatMap(({ picks }) => picks),
							),
						},
						{
							value: others.map((t, i) => (
								<div key={t.tid} className={i > 0 ? "mt-2" : undefined}>
									{side(t)}
								</div>
							)),
							...getSearchSortValues(userSide.players, userSide.picks),
						},
					];
				}}
				challengeNoRatings={challengeNoRatings}
				handleNegotiate={handleNegotiate}
				handleRemove={onRemove}
				offers={offers}
				salaryCap={salaryCap}
				salaryCapType={salaryCapType}
			/>
		);
	}

	return offers.map((offer, i) => {
		return (
			<Offer
				key={offer.hash ?? offer.tid}
				challengeNoRatings={challengeNoRatings}
				onNegotiate={() => {
					handleNegotiate(offer);
				}}
				onRemove={
					onRemove
						? () => {
								onRemove(offer);
							}
						: undefined
				}
				salaryCap={salaryCap}
				salaryCapType={salaryCapType}
				hideTopTeamOvrs
				first={i === 0}
				{...offer}
			>
				<div
					className={clsx("d-flex", {
						"gap-5": !isMultiTeam(offer.teams),
						"flex-wrap column-gap-5 row-gap-3": isMultiTeam(offer.teams),
					})}
				>
					{offer.summary.teams.map((t) => {
						return (
							<div key={t.tid}>
								<SummaryTeam
									hideFinanceInfo
									missingAssets={missingFor(offer, t.tid)}
									showInlinePlayerInfo
									summary={offer.summary}
									t={t}
								/>
							</div>
						);
					})}
				</div>
			</Offer>
		);
	});
};
