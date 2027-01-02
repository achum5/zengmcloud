import type { View } from "../../../common/types.ts";
import { helpers } from "../../util/helpers.ts";
import { PlayerNameLabels } from "../../components/PlayerNameLabels.tsx";
import { MaybeLink } from "../../components/MaybeLink.tsx";
import { PHASE } from "../../../common/constants.ts";
import PickText from "./PickText.tsx";
import type { PlayerOutcome } from "../../../worker/views/tradeSummary.ts";
import { useLocal } from "../../util/local.ts";

// WHAT ONE SIDE OF A TRADE GOT, as its Trade Summary lists it: each man with
// his contract, ratings, age and what he did after; each pick; the side's
// total. The page shows it under the side's heading, and a trade's quick look
// (LinkPreview) shows the same, unlinked (linked false) and without the total,
// which its band carries.

type TradeTeam = View<"tradeSummary">["teams"][number];

const Outcome = ({
	linked,
	outcome,
}: {
	linked: boolean;
	outcome: PlayerOutcome;
}) => {
	if (!outcome) {
		return null;
	}

	if (
		outcome.type === "freeAgent" ||
		outcome.type === "godMode" ||
		outcome.type === "sisyphus"
	) {
		const actualSeason =
			outcome.phase > PHASE.PLAYOFFS ? outcome.season + 1 : outcome.season;
		const how =
			outcome.type === "freeAgent"
				? "Signed as a free agent with"
				: outcome.type === "godMode"
					? "God Mode to"
					: "Sisyphus Mode to";
		return (
			<div>
				{how}{" "}
				<MaybeLink
					href={helpers.leagueUrl([
						"roster",
						`${outcome.abbrev}_${outcome.tid}`,
						actualSeason,
					])}
					linked={linked}
				>
					{outcome.abbrev} in {outcome.season}
				</MaybeLink>
			</div>
		);
	} else if (outcome.type === "retired") {
		return <div>Retired in {outcome.season}</div>;
	} else if (outcome.type === "stillOnTeam") {
		return null;
	} else if (outcome.type === "trade") {
		if (outcome.eid === undefined) {
			return (
				<div>
					Traded to {outcome.abbrev} in {outcome.season}
				</div>
			);
		} else {
			return (
				<div>
					Traded to{" "}
					<MaybeLink
						href={helpers.leagueUrl(["trade_summary", outcome.eid])}
						linked={linked}
					>
						{outcome.abbrev} in {outcome.season}
					</MaybeLink>
				</div>
			);
		}
	} else if (outcome.type === "tradeBeforeDraft") {
		return "Traded before draft";
	}
};

// Where it came from, in a trade of three teams or more.
const From = ({ asset: { from } }: { asset: TradeTeam["assets"][number] }) =>
	from ? `, from ${from.abbrev}` : null;

// "0.0 WS after trade (all with SAC)": a man's, or a side's.
export const afterTrade = (
	stat: string,
	value: number,
	valueTeam: number,
	abbrev: string,
) =>
	`${helpers.roundStat(value, "ws")} ${stat} after trade (${
		value === valueTeam ? "all" : helpers.roundStat(valueTeam, "ws")
	} with ${abbrev})`;

export const TradeAssets = ({
	linked = true,
	season,
	showTotal = true,
	stat,
	t,
}: {
	linked?: boolean;
	season: number;
	showTotal?: boolean;
	stat: string;
	t: TradeTeam;
}) => {
	const { challengeNoRatings } = useLocal(["challengeNoRatings"]);

	return (
		<>
			{t.assets.length === 0 ? <div className="mb-2">Nothing!</div> : null}
			{t.assets.map((asset, i) => {
				if (asset.type === "player" || asset.type === "realizedPick") {
					return (
						<div key={i} className="mb-2">
							<div>
								<PlayerNameLabels
									pid={asset.pid}
									pos={asset.pos}
									season={asset.type === "player" ? season : undefined}
									skills={asset.skills}
									defaultWatch={asset.watch}
									legacyName={asset.name}
									disableNameLink={!linked}
									hideRatingsPopover={!linked}
								/>
							</div>
							<div>
								{asset.type === "player" ? (
									<>
										{helpers.formatCurrency(asset.contract.amount / 1000, "M")}{" "}
										thru {asset.contract.exp}
										<From asset={asset} />
									</>
								) : (
									<span className="text-body-secondary">
										via{" "}
										<PickText asset={asset} linked={linked} season={season} />
										<From asset={asset} />
									</span>
								)}
								<br />
								{!challengeNoRatings || asset.retiredYear !== Infinity
									? `${asset.ovr} ovr, ${asset.pot} pot, `
									: null}
								{asset.age} years old
								<br />
								{afterTrade(stat, asset.stat, asset.statTeam, t.abbrev)}
							</div>
							<Outcome linked={linked} outcome={asset.outcome} />
						</div>
					);
				}

				if (asset.type === "deletedPlayer") {
					return (
						<div key={i} className="mb-2">
							{asset.name}
							<br />
							{helpers.formatCurrency(
								asset.contract.amount / 1000,
								"M",
							)} thru {asset.contract.exp}
							<From asset={asset} />
						</div>
					);
				}

				if (asset.type === "unrealizedPick") {
					return (
						<div key={i} className="mb-2">
							<PickText asset={asset} linked={linked} season={season} />
							<From asset={asset} />
						</div>
					);
				}

				return "???";
			})}
			{t.assets.length === 0 || !showTotal ? null : (
				<b>
					{t.statSum === t.statSumTeam ? (
						afterTrade(stat, t.statSum, t.statSumTeam, t.abbrev)
					) : (
						<>
							{helpers.roundStat(t.statSum, "ws")} {stat} after trade (total)
							<br />
							{helpers.roundStat(t.statSumTeam, "ws")} {stat} after trade (with{" "}
							{t.abbrev})
						</>
					)}
				</b>
			)}
		</>
	);
};
