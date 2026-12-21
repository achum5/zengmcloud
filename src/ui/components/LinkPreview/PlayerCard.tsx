import { useLayoutEffect, useRef } from "react";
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

// His face on the band: as tall as the rows beside it (the words set the
// band's height, never him) and as wide as that makes his picture (2:3), up
// to its full size; so a short band shows all of him, smaller, standing on
// its foot, and the card stays its size.
const BandFace = ({ pid, season }: { pid: number; season: number }) => {
	const ref = useRef<HTMLSpanElement>(null);
	useLayoutEffect(() => {
		const span = ref.current;
		if (!span) {
			return;
		}
		const fit = (height: number) => {
			span.style.width = `${(height * 2) / 3}px`;
		};
		fit(span.getBoundingClientRect().height);
		const observer = new ResizeObserver(([entry]) => {
			if (entry) {
				fit(entry.contentRect.height);
			}
		});
		observer.observe(span);
		return () => {
			observer.disconnect();
		};
	}, []);
	return (
		<span ref={ref} className="lp-big-face">
			<Face pid={pid} season={season} className="lp-big-face-picture" />
		</span>
	);
};

// A PLAYER AT A GLANCE (a link's quick look, see LinkPreview): the top of his
// page, compact. On his team's colors: who he is with his Overall, Potential
// and skills, his contract and draft under; then his page's own ratings
// overview and Summary table.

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
				revealed: p.revealed,
			})
		: undefined;

	const kicker = [
		p.jerseyNumber ? `#${p.jerseyNumber}` : undefined,
		p.pos,
		p.abbrev,
		p.classYear,
	]
		.filter(Boolean)
		.join(" · ");

	return (
		<>
			<div
				className="lp-band lp-band-1 lp-band-player lp-band-glance"
				style={brandVars(p.colors)}
			>
				<BandFace pid={p.pid} season={p.season} />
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
				{overview || p.skills.length > 0 ? (
					<div className="lp-band-ovr">
						{overview ? (
							<>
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
							</>
						) : null}
						<SkillsBlock className="lp-band-skills" skills={p.skills} />
					</div>
				) : null}
				{p.bio.length > 0 || p.injury ? (
					<div className="lp-band-bio">
						{p.bio.map((part, i) => (
							<span key={i}>
								{i > 0 ? " · " : null}
								<span className="text-nowrap">{part}</span>
							</span>
						))}
						{p.injury ? (
							<span className="lp-injury">
								<InjuryBadge injury={p.injury} /> {p.injury.type}
							</span>
						) : null}
					</div>
				) : null}
			</div>
			<div className="lp-player-body">
				{showRatings ? (
					<RatingsOverview
						ratings={p.ratings}
						tid={p.tid}
						draftYear={p.draftYear}
						proFrom={p.proFrom}
						revealed={p.revealed}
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
