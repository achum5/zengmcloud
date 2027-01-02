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
import { getToTids, OvrChange } from "../../views/Trade/Summary.tsx";
import {
	teamOvrDeltaBand,
	teamOvrDeltaSymbols,
} from "../../../common/teamRatings.ts";
import { orderBy } from "../../../common/utils.ts";
import type { OfferType } from "./Offer.tsx";
import { wrappedActionCell } from "../../components/wrappedActionCell.ts";

// A cell about the other team in an offer: with more than one, a line for each.
const lineEach = (cells: DataTableCell[]): DataTableCell => {
	const [first] = cells;
	if (cells.length === 1) {
		return first!;
	}
	const parts = cells.map((cell) =>
		typeof cell === "object" && cell !== null && "value" in cell
			? {
					sortValue: cell.value as string | number | undefined,
					...cell,
				}
			: { value: cell, sortValue: cell as string | number | undefined },
	);
	return {
		value: parts.map(({ value }, i) => <div key={i}>{value}</div>),
		sortValue: parts[0]!.sortValue,
		searchValue: parts
			.map((part) =>
				"searchValue" in part ? part.searchValue : part.sortValue,
			)
			.join(" "),
	};
};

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
	handleNegotiate: (offer: Offer) => void;
	handleRemove?: (offer: Offer) => void;
	// When every offer trades away the same players (Trading Block)
	hideTradeMood?: boolean;
	offers: Offer[];
} & Pick<LocalStateUI, "salaryCap" | "salaryCapType">) => {
	const { hideTeamRatings, teamInfoCache } = useLocal([
		"hideTeamRatings",
		"teamInfoCache",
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
		const [user, ...others] = offer.summary.teams;
		const otherSides = offer.sides.slice(1);
		if (otherSides.some(({ tid }) => !teamInfoCache[tid])) {
			return {
				key: i,
				data: [],
			};
		}

		return {
			key: i,
			data: [
				wrappedActionCell(<SaveTrade tradeTeams={offer.teams} />),
				lineEach(
					otherSides.map(({ tid }) =>
						wrappedTeamAbbrevLink({
							tid,
							abbrev: teamInfoCache[tid]!.abbrev,
						}),
					),
				),
				lineEach(otherSides.map((side) => helpers.formatRecord(side))),
				!challengeNoRatings ? ovrCell(user) : null,
				!challengeNoRatings ? lineEach(others.map(ovrCell)) : null,
				...getAssetColContents(offer),
				lineEach(
					otherSides.map(({ payroll }) =>
						wrappedCurrency(
							(salaryCapType === "none" ? payroll : salaryCap - payroll) / 1000,
							"M",
						),
					),
				),
				...(hideTradeMood
					? []
					: [
							user.tradeMood
								? {
										value: (
											<span className="text-nowrap">
												<TradeMoodValue mood={user.tradeMood} />
												<TradeMoodButton
													pids={user.trade.map((p) => p.pid)}
													tid={user.tid}
													toTids={getToTids(offer.summary, user)}
												/>
											</span>
										),
										sortValue: user.tradeMood.after,
										searchValue: user.tradeMood.after.toFixed(2),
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
								handleNegotiate(offer);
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
