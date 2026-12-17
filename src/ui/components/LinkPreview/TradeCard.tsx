import { TeamLogoInline } from "../TeamLogoInline.tsx";
import { bannerColors, matchupVars } from "../TeamBanner.tsx";
import { formatGameDate } from "../../../common/calendarDates.ts";
import { Tile } from "./parts.tsx";
import type { LinkPreviewTradeCard } from "../../../common/linkPreview.ts";

// A TRADE AT A GLANCE (a link's quick look, see LinkPreview): both teams on
// their colors, and under each what it got.
export const TradeCard = ({ trade }: { trade: LinkPreviewTradeCard }) => {
	const { teams } = trade;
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
					</div>
				))}
				<div className="lp-mid" style={{ order: 1 }}>
					<div className="lp-mid-status">Trade</div>
					<div className="lp-mid-when">
						{trade.date ? formatGameDate(trade.date, "withYear") : trade.season}
					</div>
				</div>
			</div>
			<div className="lp-cols lp-cols-flush">
				{teams.map((t) => (
					<div key={t.tid} className="lp-col">
						{t.assets.length === 0 ? (
							<div className="lp-man-line">Nothing</div>
						) : (
							t.assets.map((tile, i) => (
								<Tile key={i} tile={tile} season={trade.season} />
							))
						)}
					</div>
				))}
			</div>
		</>
	);
};
