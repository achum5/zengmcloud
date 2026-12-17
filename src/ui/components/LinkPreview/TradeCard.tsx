import { TeamLogoInline } from "../TeamLogoInline.tsx";
import { bannerColors, matchupVars } from "../TeamBanner.tsx";
import { formatGameDate } from "../../../common/calendarDates.ts";
import { PHASE_TEXT } from "../../../common/constants.ts";
import { helpers } from "../../util/helpers.ts";
import { TradeAssets } from "../../views/TradeSummary/TradeAssets.tsx";
import type { LinkPreviewTradeCard } from "../../../common/linkPreview.ts";

// A TRADE AT A GLANCE (a link's quick look, see LinkPreview): its Trade
// Summary, compact. Both teams on their colors, each with what it got's
// total after the trade where a game's score would be; under each, what it
// got, as the page lists it.
export const TradeCard = ({ trade }: { trade: LinkPreviewTradeCard }) => {
	const { stat, teams } = trade;
	return (
		<>
			<div
				className="lp-band lp-band-2"
				style={matchupVars(teams[0].colors, teams[1].colors)}
			>
				{teams.map((t, i) => (
					// (Its class written out whole - see GameCard.)
					<div
						key={t.tid}
						className={i === 0 ? "lp-side lp-side-0" : "lp-side lp-side-1"}
						style={{ order: i === 0 ? 0 : 2 }}
					>
						<TeamLogoInline
							imgURL={t.imgURL}
							imgURLSmall={t.imgURLSmall}
							includePlaceholderIfNoLogo
							on={bannerColors(t.colors).bg}
							size={30}
						/>
						<div className="lp-side-words">
							<div className="lp-side-abbrev">{t.abbrev}</div>
							<div className="lp-side-sub">received</div>
						</div>
						{t.assets.length > 0 ? (
							<div className="lp-big lp-big-stat">
								{helpers.roundStat(t.statSum, "ws")}
								<div className="lp-big-label">
									{stat} after
									{t.statSum === t.statSumTeam
										? null
										: ` (${helpers.roundStat(t.statSumTeam, "ws")} ${t.abbrev})`}
								</div>
							</div>
						) : null}
					</div>
				))}
				<div className="lp-mid" style={{ order: 1 }}>
					<div className="lp-mid-status">Trade</div>
					<div className="lp-mid-when">
						{trade.date
							? formatGameDate(trade.date, "withYear")
							: `${trade.season} ${PHASE_TEXT[trade.phase]}`}
					</div>
				</div>
			</div>
			<div className="lp-cols lp-cols-flush lp-trade">
				{teams.map((t) => (
					<div key={t.tid} className="lp-col">
						<TradeAssets
							linked={false}
							season={trade.season}
							showTotal={false}
							stat={stat}
							t={t}
						/>
					</div>
				))}
			</div>
		</>
	);
};
