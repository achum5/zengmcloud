import { TeamLogoInline } from "../TeamLogoInline.tsx";
import { brandVars, bannerColors } from "../TeamBanner.tsx";
import { Height } from "../Height.tsx";
import { Weight } from "../Weight.tsx";
import { SkillsBlock } from "../SkillsBlock.tsx";
import { RatingWithChange } from "../RatingWithChange.tsx";
import { useLocal } from "../../util/local.ts";
import {
	RatingsOverview,
	ratingsOverviewRow,
} from "../../views/Player/RatingsOverview.tsx";
import { StatsSummary } from "../../views/Player/StatsSummary.tsx";
import { Face, InjuryBadge } from "./parts.tsx";
import type { LinkPreviewPlayerCard } from "../../../common/linkPreview.ts";
import type { PlayerStatAttr } from "../../../common/types.ts";

// A PLAYER AT A GLANCE (a link's quick look, see LinkPreview): the top of his
// page, compact. His bio in brief on his team's colors with his Overall and
// Potential, then his page's own ratings overview and Summary table.

export const PlayerCard = ({ p }: { p: LinkPreviewPlayerCard }) => {
	const {
		challengeNoRatings,
		phase,
		season: currentSeason,
	} = useLocal(["challengeNoRatings", "phase", "season"]);

	// As his page: no ratings for a retired career, or in a no-ratings league.
	const showRatings = !p.retired && !challengeNoRatings && p.ratings.length > 0;
	const overview = showRatings
		? ratingsOverviewRow({
				ratings: p.ratings,
				tid: p.tid,
				draftYear: p.draftYear,
				proFrom: p.proFrom,
			})
		: undefined;

	const kicker = [
		p.jerseyNumber ? `#${p.jerseyNumber}` : undefined,
		p.pos,
		p.abbrev,
	]
		.filter(Boolean)
		.join(" · ");

	return (
		<>
			<div
				className="lp-band lp-band-1 lp-band-player"
				style={brandVars(p.colors)}
			>
				<Face pid={p.pid} season={p.season} className="lp-big-face" />
				<div className="lp-band-words">
					<div className="lp-kicker">
						{p.tid >= 0 ? (
							<TeamLogoInline
								imgURL={p.imgURL}
								imgURLSmall={p.imgURLSmall}
								on={bannerColors(p.colors).bg}
								size={16}
							/>
						) : null}
						{kicker}
					</div>
					<div className="lp-title">{p.name}</div>
					<div className="lp-band-sub">
						{p.age !== undefined ? `${p.age} yo · ` : null}
						<Height inches={p.hgt} />, <Weight pounds={p.weight} />
					</div>
				</div>
				{overview ? (
					<div className="lp-band-ovr">
						<div>
							Overall:{" "}
							<RatingWithChange change={overview.change("ovr")}>
								{overview.currentSeason.ovr}
							</RatingWithChange>
						</div>
						<div>
							Potential:{" "}
							<RatingWithChange change={overview.change("pot")}>
								{overview.currentSeason.pot}
							</RatingWithChange>
						</div>
					</div>
				) : null}
			</div>
			<div className="lp-player-body">
				<div className="lp-player-bio">
					<span className="lp-player-bio-words">{p.bio.join(" · ")}</span>
					{p.injury ? (
						<span className="lp-injury">
							<InjuryBadge injury={p.injury} /> {p.injury.type}
						</span>
					) : null}
					<SkillsBlock className="lp-skills" skills={p.skills} />
				</div>
				{showRatings ? (
					<RatingsOverview
						ratings={p.ratings}
						tid={p.tid}
						draftYear={p.draftYear}
						proFrom={p.proFrom}
						hideOverall
					/>
				) : null}
				{p.careerStats.gp > 0
					? p.statSummary.map(({ name, onlyShowIf, stats }) => (
							<StatsSummary
								key={name}
								name={name}
								onlyShowIf={onlyShowIf}
								position={p.ratings.at(-1)?.pos ?? p.pos ?? ""}
								phase={phase}
								currentSeason={currentSeason}
								stats={stats as PlayerStatAttr[]}
								p={p as any}
							/>
						))
					: null}
			</div>
		</>
	);
};
