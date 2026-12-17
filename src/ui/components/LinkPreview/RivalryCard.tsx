import { TeamLogoInline } from "../TeamLogoInline.tsx";
import { bannerColors, matchupVars } from "../TeamBanner.tsx";
import { Recent, Totals } from "../../views/Rivalry.tsx";
import type { LinkPreviewRivalryCard } from "../../../common/linkPreview.ts";

// TWO TEAMS ALL TIME (a link's quick look, see LinkPreview): both on their
// colors with their wins against each other, then the Rivalry page's own
// All-time table and latest games, side by side.
export const RivalryCard = ({ r }: { r: LinkPreviewRivalryCard }) => {
	const { teams } = r;
	const [a, b] = teams;
	return (
		<>
			<div
				className="lp-band lp-band-2"
				style={matchupVars(a.colors, b.colors)}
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
							<div className="lp-side-sub">wins</div>
						</div>
						<div className="lp-big">{t.won}</div>
					</div>
				))}
				<div className="lp-mid" style={{ order: 1 }}>
					<div className="lp-mid-status">All time</div>
					<div className="lp-mid-when">
						{r.tied > 0 ? `${r.tied} tied` : r.college ? "" : "regular season"}
					</div>
				</div>
			</div>
			<div className="lp-player-body lp-page lp-rail">
				<div className="row">
					<div>
						<Totals
							college={r.page.college}
							meetings={r.page.meetings}
							seasons={r.page.seasons}
							teams={r.page.teams}
						/>
					</div>
					<div>
						<Recent
							college={r.page.college}
							linked={false}
							recent={r.page.recent}
							teams={r.page.teams}
						/>
					</div>
				</div>
			</div>
		</>
	);
};
