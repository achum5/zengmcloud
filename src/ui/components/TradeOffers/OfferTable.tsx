import clsx from "clsx";
import { helpers } from "../../util/helpers.ts";
import { useLocal } from "../../util/local.ts";
import { getCols } from "../../../common/getCols.ts";
import type { LocalStateUI } from "../../../common/types.ts";
import {
	DataTable,
	type Col,
	type DataTableCell,
} from "../DataTable/index.tsx";
import { HelpPopover } from "../HelpPopover.tsx";
import { formatWhen } from "../AutoPlayScheduleTable.tsx";
import { SaveTrade } from "../SaveTrade.tsx";
import { TradeMoodButton, TradeMoodValue } from "../TradeMood.tsx";
import { wrappedCurrency } from "../wrappedCurrency.ts";
import { wrappedTeamAbbrevLink } from "../TeamAbbrevLink.tsx";
import { OvrChange } from "../../views/Trade/Summary.tsx";
import {
	teamOvrDeltaBand,
	teamOvrDeltaSymbols,
} from "../../../common/teamRatings.ts";
import { orderBy } from "../../../common/utils.ts";
import type { OfferType } from "./Offer.tsx";
import { wrappedActionCell } from "../../components/wrappedActionCell.ts";

export const OfferTable = <Offer extends OfferType>({
	assetCols,
	challengeNoRatings,
	getAssetColContents,
	handleNegotiate,
	handleRemove,
	hideTradeMood,
	offers,
	salaryCap,
	salaryCapType,
}: {
	assetCols: Col[];
	challengeNoRatings: boolean;
	getAssetColContents: (offer: OfferType) => DataTableCell[];
	handleNegotiate: (tradeInfo: {
		tid: number;
		pids: number[];
		pidsUser: number[];
		dpids: number[];
		dpidsUser: number[];
	}) => void;
	handleRemove?: (offer: Offer) => void;
	// When every offer trades away the same players (Trading Block)
	hideTradeMood?: boolean;
	offers: Offer[];
} & Pick<LocalStateUI, "salaryCap" | "salaryCapType">) => {
	const { hideTeamRatings, teamInfoCache, userTid } = useLocal([
		"hideTeamRatings",
		"teamInfoCache",
		"userTid",
	]);

	const showEnds = offers.some((offer) => offer.endsAt !== undefined);
	const offerCols = getCols(
		[
			"",
			"Team",
			"Record",
			// Not "Ovr": that is a player's rating, which Coarse Ratings sorts by
			// its tens digit. These are a team's.
			"Team Rating",
			"Team Rating",
			salaryCapType === "none" ? "Payroll" : "Cap Space",
			...(hideTradeMood ? [] : ["Traded Away"]),
			"Cap",
			...(showEnds ? ["Ends"] : []),
			"Actions",
		],
		{
			"": {
				width: "1px",
			},
			Actions: {
				sortSequence: [],
				width: "1px",
			},
		},
	);
	offerCols[3]!.title = hideTeamRatings ? "Your Δ" : "Your Ovr";
	offerCols[3]!.desc = "Your team's change in ovr rating";
	offerCols[4]!.title = hideTeamRatings ? "Other Δ" : "Other Ovr";
	offerCols[4]!.desc = "Other team's change in ovr rating";
	// Asset columns sort by a number, but display lists of players and picks
	offerCols.splice(
		5,
		0,
		...assetCols.map((col) => ({ ...col, align: "left" as const })),
	);

	// With team ratings hidden, the cell shows the band the change is in, and
	// that is all the column sorts and searches by: "++++" above "+++", and
	// nothing about which "+++" is the bigger one.
	const ovrCell = ({
		ovrBefore,
		ovrAfter,
	}: {
		ovrBefore: number;
		ovrAfter: number;
	}) => {
		const diff = ovrAfter - ovrBefore;
		return {
			value: <OvrChange before={ovrBefore} after={ovrAfter} />,
			sortValue: hideTeamRatings ? teamOvrDeltaBand(diff) : ovrAfter,
			// Searching has to match what is on screen, or typing "+++" finds
			// nothing while typing the hidden number finds a row.
			searchValue: hideTeamRatings
				? teamOvrDeltaSymbols(diff)
				: `${ovrBefore} ${ovrAfter}`,
		};
	};

	// Offers in the same band tie, and a tie keeps the order the rows came in, so
	// they come in by team name.
	const offersByTeam = orderBy(
		offers.map((offer, i) => ({ offer, i })),
		({ offer }) => teamInfoCache[offer.tid]?.abbrev ?? "",
	);

	const offerRows = offersByTeam.map(({ offer, i }) => {
		const salaryCapOrPayroll =
			salaryCapType === "none" ? offer.payroll : salaryCap - offer.payroll;

		const t = teamInfoCache[offer.tid];
		if (!t) {
			return {
				key: i,
				data: [],
			};
		}

		return {
			key: i,
			data: [
				wrappedActionCell(
					<SaveTrade
						tradeTeams={[
							{
								pids: offer.pidsUser,
								dpids: offer.dpidsUser,
								tid: userTid,
							},
							{
								pids: offer.pids,
								dpids: offer.dpids,
								tid: offer.tid,
							},
						]}
					/>,
				),
				wrappedTeamAbbrevLink({ tid: offer.tid, abbrev: t.abbrev }),
				helpers.formatRecord(offer),
				!challengeNoRatings ? ovrCell(offer.summary.teams[1]) : null,
				!challengeNoRatings ? ovrCell(offer.summary.teams[0]) : null,
				...getAssetColContents(offer),
				wrappedCurrency(salaryCapOrPayroll / 1000, "M"),
				...(hideTradeMood
					? []
					: [
							offer.summary.teams[0].tradeMood
								? {
										value: (
											<span className="text-nowrap">
												<TradeMoodValue
													mood={offer.summary.teams[0].tradeMood}
												/>
												<TradeMoodButton
													pids={offer.pidsUser}
													tid={userTid}
													toTid={offer.tid}
												/>
											</span>
										),
										sortValue: offer.summary.teams[0].tradeMood.after,
										searchValue:
											offer.summary.teams[0].tradeMood.after.toFixed(2),
									}
								: null,
						]),
				{
					value: offer.summary.warning ? (
						<HelpPopover className="fs-4">{offer.summary.warning}</HelpPopover>
					) : null,
					searchValue: offer.summary.warning,
					sortValue: offer.summary.warningAmount ?? 0,
					classNames: clsx(
						"text-center",
						offer.summary.warning ? "table-danger" : undefined,
					),
				},
				...(showEnds
					? [
							offer.endsAt === undefined
								? null
								: {
										value: formatWhen(offer.endsAt),
										sortValue: offer.endsAt,
										classNames: "text-nowrap",
									},
						]
					: []),
				wrappedActionCell(
					<div className="d-flex align-items-center">
						<button
							type="submit"
							className="btn btn-light-bordered"
							onClick={() => {
								handleNegotiate({
									tid: offer.tid,
									pids: offer.pids,
									pidsUser: offer.pidsUser,
									dpids: offer.dpids,
									dpidsUser: offer.dpidsUser,
								});
							}}
						>
							Negotiate
						</button>
						{handleRemove ? (
							<button
								type="button"
								className="btn-close ms-2 p-0"
								title="Remove trade from list"
								onClick={() => {
									handleRemove(offer);
								}}
							/>
						) : null}
					</div>,
				),
			],
		};
	});

	if (offerRows.length === 0) {
		return null;
	}

	return (
		<DataTable
			className="align-top-all"
			clickable={false}
			cols={offerCols}
			defaultSort={[1, "asc"]}
			name={`TradingBlock:Offers`}
			rows={offerRows}
			small={false}
		/>
	);
};
