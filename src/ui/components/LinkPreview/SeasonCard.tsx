import { TeamLogoInline } from "../TeamLogoInline.tsx";
import { bannerColors, brandVars } from "../TeamBanner.tsx";
import { Tile } from "./parts.tsx";
import type { LinkPreviewSeasonCard } from "../../../common/linkPreview.ts";

// A SEASON AT A GLANCE (a link's quick look, see LinkPreview): its champion
// on its colors with the finals, then its top awards two by two.
export const SeasonCard = ({ s }: { s: LinkPreviewSeasonCard }) => {
	const { champ, finals } = s;
	return (
		<>
			<div className="lp-band lp-band-1" style={brandVars(champ?.colors)}>
				{champ ? (
					<TeamLogoInline
						imgURL={champ.imgURL}
						imgURLSmall={champ.imgURLSmall}
						includePlaceholderIfNoLogo
						on={bannerColors(champ.colors).bg}
						size={44}
					/>
				) : null}
				<div className="lp-band-words">
					<div className="lp-kicker">
						{s.season}
						{s.college ? " college" : ""} {champ ? "champions" : "season"}
					</div>
					<div className="lp-title">
						{champ ? `${champ.region} ${champ.name}` : "Season Summary"}
					</div>
					{champ ? (
						<div className="lp-band-sub">
							{[
								finals
									? `Beat ${finals.opp} ${finals.won}-${finals.lost} in the finals`
									: undefined,
								champ.record,
							]
								.filter(Boolean)
								.join(" · ")}
						</div>
					) : null}
				</div>
			</div>
			{s.awards.length > 0 ? (
				<div className="lp-cols lp-cols-flush">
					{s.awards.map((tile) => (
						<Tile key={tile.label} tile={tile} season={s.season} />
					))}
				</div>
			) : null}
		</>
	);
};
