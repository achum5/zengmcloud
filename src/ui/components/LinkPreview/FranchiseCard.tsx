import { helpers } from "../../util/helpers.ts";
import { TeamLogoInline } from "../TeamLogoInline.tsx";
import { bannerColors, brandVars } from "../TeamBanner.tsx";
import { Face } from "./parts.tsx";
import type { LinkPreviewFranchiseCard } from "../../../common/linkPreview.ts";

// A FRANCHISE AT A GLANCE (a link's quick look, see LinkPreview): its band
// with its record all time, its seasons, playoffs and titles across, and
// its best men.

// "Kon Knueppel" -> "Knueppel".
const lastName = (name: string) => {
	const i = name.indexOf(" ");
	return i > 0 ? name.slice(i + 1) : name;
};

const Count = ({ label, value }: { label: string; value: number }) => (
	<div className="lp-stat">
		<div className="lp-stat-label">{label}</div>
		<div className="lp-stat-value">{value}</div>
	</div>
);

export const FranchiseCard = ({ f }: { f: LinkPreviewFranchiseCard }) => {
	const { team } = f;
	return (
		<>
			<div className="lp-band lp-band-1" style={brandVars(team.colors)}>
				<TeamLogoInline
					imgURL={team.imgURL}
					imgURLSmall={team.imgURLSmall}
					includePlaceholderIfNoLogo
					on={bannerColors(team.colors).bg}
					size={44}
				/>
				<div className="lp-band-words">
					<div className="lp-kicker">{team.region} · all time</div>
					<div className="lp-title">{team.name}</div>
					<div className="lp-band-sub">
						{helpers.formatRecord(f)}
						{f.lastTitle !== undefined ? ` · Last title ${f.lastTitle}` : null}
					</div>
				</div>
			</div>
			<div className="lp-stats">
				<Count label="Seasons" value={f.numSeasons} />
				<Count label="Playoffs" value={f.playoffs} />
				<Count label="Finals" value={f.finals} />
				<Count label="Titles" value={f.titles} />
			</div>
			{f.players.length > 0 ? (
				<div className="lp-five">
					{f.players.map((p) => (
						<div key={p.pid} className="lp-five-man">
							{p.pid !== undefined ? (
								<Face pid={p.pid} season={f.season} className="lp-five-face" />
							) : null}
							<div className="lp-five-name">{lastName(p.name)}</div>
							<div className="lp-five-sub">{p.label}</div>
							{p.sub ? <div className="lp-five-sub">{p.sub}</div> : null}
						</div>
					))}
				</div>
			) : null}
		</>
	);
};
