import { brandVars } from "../TeamBanner.tsx";
import { TeamLogoInline } from "../TeamLogoInline.tsx";
import type { LinkPreviewStandingsCard } from "../../../common/linkPreview.ts";

// A SEASON'S STANDINGS AT A GLANCE (a link's quick look, see LinkPreview):
// the top of each conference side by side, place, team, record.
export const StandingsCard = ({ s }: { s: LinkPreviewStandingsCard }) => (
	<>
		<div className="lp-band lp-band-1" style={brandVars(undefined)}>
			<div className="lp-band-words">
				<div className="lp-kicker">{s.season}</div>
				<div className="lp-title">Standings</div>
			</div>
		</div>
		<div className="lp-cols lp-cols-flush">
			{s.groups.map((group) => (
				<div key={group.name} className="lp-col">
					<div className="lp-tile-label">{group.name}</div>
					{group.teams.map((t) => (
						<div key={t.tid} className="lp-standing">
							<span className="lp-standing-rank">{t.rank}</span>
							<TeamLogoInline
								imgURL={t.imgURL}
								imgURLSmall={t.imgURLSmall}
								includePlaceholderIfNoLogo
								size={16}
							/>
							<span className="lp-standing-abbrev">{t.abbrev}</span>
							<span className="lp-standing-record">{t.record}</span>
						</div>
					))}
					{group.numTeams > group.teams.length ? (
						<div className="lp-scores-more">
							+{group.numTeams - group.teams.length} more
						</div>
					) : null}
				</div>
			))}
		</div>
	</>
);
