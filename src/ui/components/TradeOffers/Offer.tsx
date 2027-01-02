import { Fragment, type ReactNode } from "react";
import { helpers } from "../../util/helpers.ts";
import { useLocal } from "../../util/local.ts";
import type { LocalStateUI } from "../../../common/types.ts";
import type api from "../../../worker/api/index.ts";
import type { MissingAsset } from "../../../worker/views/savedTrades.ts";
import { getToTids, OvrChange } from "../../views/Trade/Summary.tsx";
import { formatWhen } from "../AutoPlayScheduleTable.tsx";
import { SaveTrade } from "../SaveTrade.tsx";
import { TradeMoodLine } from "../TradeMood.tsx";

export type OfferType = Omit<
	Awaited<ReturnType<(typeof api)["main"]["getTradingBlockOffers"]>>[0],
	"missing" | "willing"
> & {
	missing?: MissingAsset[];
	willing?: boolean;
	// (Another GM's, which stands so long.)
	endsAt?: number;
};

type OfferProps = {
	children: ReactNode;
	challengeNoRatings: boolean;
	first: boolean;
	hideTopTeamOvrs?: boolean;
	// When every offer trades away the same players (Trading Block)
	hideTradeMood?: boolean;
	onNegotiate: () => void;
	onRemove?: () => void;
} & OfferType &
	Pick<LocalStateUI, "salaryCap" | "salaryCapType">;

export const Offer = (props: OfferProps) => {
	const {
		challengeNoRatings,
		children,
		endsAt,
		first,
		hideTopTeamOvrs,
		hideTradeMood,
		onNegotiate,
		onRemove,
		salaryCap,
		salaryCapType,
		sides,
		summary,
		teams,
	} = props;

	const salaryCapOrPayrollText =
		salaryCapType === "none" ? "payroll" : "cap space";

	const { hideTeamRatings, teamInfoCache } = useLocal([
		"hideTeamRatings",
		"teamInfoCache",
	]);

	const [user, ...others] = summary.teams;
	const otherSides = sides.slice(1).flatMap((side) => {
		const teamInfo = teamInfoCache[side.tid];
		return teamInfo ? [{ ...side, teamInfo }] : [];
	});
	if (otherSides.length !== others.length) {
		return null;
	}

	return (
		<div className={first ? undefined : "mt-4"} style={{ maxWidth: 1125 }}>
			<div className="d-flex align-items-center mb-2">
				<h2 className="mb-0">
					{otherSides.map(({ teamInfo, tid }, i) => (
						<Fragment key={tid}>
							{i > 0 ? ", " : null}
							<a
								href={helpers.leagueUrl([
									"roster",
									`${teamInfo.abbrev}_${tid}`,
								])}
							>
								{teamInfo.region} {teamInfo.name}
							</a>
						</Fragment>
					))}
				</h2>
				<SaveTrade className="ms-4" tradeTeams={teams} />
				{onRemove ? (
					<button
						type="button"
						className="btn-close ms-4"
						title="Remove trade from list"
						onClick={onRemove}
					/>
				) : null}
			</div>
			<div
				className="mb-3 d-sm-flex justify-content-between"
				style={{ maxWidth: 500 }}
			>
				<div>
					{otherSides.map((side) => (
						<div key={side.tid}>
							{otherSides.length > 1 ? `${side.teamInfo.abbrev}: ` : null}
							{helpers.formatRecord(side)},{" "}
							{helpers.formatCurrency(
								(salaryCapType === "none"
									? side.payroll
									: salaryCap - side.payroll) / 1000,
								"M",
							)}{" "}
							{salaryCapOrPayrollText}
						</div>
					))}
				</div>
				{endsAt === undefined ? null : <div>Ends {formatWhen(endsAt)}</div>}
				{user.tradeMood && !hideTradeMood ? (
					<TradeMoodLine
						mood={user.tradeMood}
						pids={user.trade.map((p) => p.pid)}
						tid={user.tid}
						toTids={getToTids(summary, user)}
					/>
				) : null}
				{!challengeNoRatings && !hideTopTeamOvrs ? (
					<>
						<div>
							Your ovr{hideTeamRatings ? " change" : ""}:{" "}
							<OvrChange before={user.ovrBefore} after={user.ovrAfter} />
						</div>
						{others.map((t) => (
							<div key={t.tid}>
								{teamInfoCache[t.tid]!.abbrev} ovr
								{hideTeamRatings ? " change" : ""}:{" "}
								<OvrChange before={t.ovrBefore} after={t.ovrAfter} />
							</div>
						))}
					</>
				) : null}
			</div>
			{children}
			{summary.warning ? (
				<p className="text-danger">{summary.warning}</p>
			) : null}

			<button
				type="submit"
				className="btn btn-light-bordered mb-4"
				onClick={onNegotiate}
			>
				Negotiate
			</button>
		</div>
	);
};
