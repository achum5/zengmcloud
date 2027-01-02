import clsx from "clsx";
import { isMultiTeam } from "../../../common/tradeSides.ts";
import useTitleBar from "../../hooks/useTitleBar.tsx";
import type { View } from "../../../common/types.ts";
import { helpers } from "../../util/helpers.ts";
import { formatGameDate } from "../../../common/calendarDates.ts";
import { PressButton } from "../../components/PressButton.tsx";
import { PHASE_TEXT } from "../../../common/constants.ts";
import Charts from "./Charts.tsx";
import { TradeAssets } from "./TradeAssets.tsx";
import TradeTree from "./TradeTree.tsx";
import { useLocal } from "../../util/local.ts";
import { toWorker } from "../../util/toWorker.ts";
import { confirm } from "../../util/confirm.tsx";
import { showNotification } from "../../util/showNotification.ts";
import { realtimeUpdate } from "../../util/realtimeUpdate.ts";

const TradeSummary = ({
	date,
	eid,
	phase,
	revertable,
	season,
	seasonsToPlot,
	stat,
	teams,
	usePts,
}: View<"tradeSummary">) => {
	const { godMode } = useLocal(["godMode"]);
	useTitleBar({
		title: "Trade Summary",
	});
	const multiTeam = isMultiTeam(teams);
	return (
		<>
			{date !== undefined ? (
				<p>
					Trade occurred on <b>{formatGameDate(date, "full")}</b>
				</p>
			) : (
				<p>
					Trade occurred during the{" "}
					<b>
						{season} {PHASE_TEXT[phase]}
					</b>
				</p>
			)}
			{revertable ? (
				<button
					className={`btn ${godMode ? "btn-god-mode" : "btn-light-bordered"} mb-3`}
					onClick={async () => {
						const proceed = await confirm(
							"Revert this trade? Everything it moved goes back.",
							{
								okText: "Revert trade",
							},
						);
						if (!proceed) {
							return;
						}
						const error = await toWorker("main", "revertTrade", eid);
						if (error) {
							showNotification({
								type: "error",
								text: error,
							});
						} else {
							// The trade no longer exists, so neither does this page.
							await realtimeUpdate([], helpers.leagueUrl(["transactions"]));
						}
					}}
				>
					Revert trade
				</button>
			) : null}
			<div className="d-lg-flex">
				<div
					className={clsx("d-sm-flex mb-3 mb-lg-0 me-lg-5", {
						"flex-wrap align-content-start row-gap-3": multiTeam,
					})}
				>
					{teams.map((t, i) => (
						<div
							key={t.tid}
							className={
								i < teams.length - 1 ? "mb-sm-0 me-sm-5 mb-3" : undefined
							}
						>
							<h2>
								<a
									href={helpers.leagueUrl([
										"roster",
										`${t.abbrev}_${t.tid}`,
										season,
									])}
								>
									{t.region} {t.name}
								</a>{" "}
								received:
								{t.press ? (
									<PressButton
										eid={eid}
										tids={[t.tid]}
										className="ms-2 align-middle"
									/>
								) : null}
							</h2>
							<TradeAssets season={season} stat={stat} t={t} />
							{t.statement ? (
								<p className="mt-3 mb-0" style={{ maxWidth: 350 }}>
									<b>{t.name}:</b> "{t.statement}"
								</p>
							) : null}
						</div>
					))}
				</div>
				<div
					className="flex-grow-1"
					style={multiTeam ? { flexBasis: 400, flexShrink: 0 } : undefined}
				>
					<Charts
						phase={phase}
						season={season}
						seasonsToPlot={seasonsToPlot}
						stat={stat}
						teams={teams}
						usePts={usePts}
					/>
				</div>
			</div>
			<TradeTree eid={eid} stat={stat} />
		</>
	);
};

export default TradeSummary;
