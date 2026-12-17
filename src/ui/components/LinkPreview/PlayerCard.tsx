import { helpers } from "../../util/helpers.ts";
import { TeamLogoInline } from "../TeamLogoInline.tsx";
import { brandVars, bannerColors } from "../TeamBanner.tsx";
import { Height } from "../Height.tsx";
import { SkillsBlock } from "../SkillsBlock.tsx";
import { Face, InjuryBadge } from "./parts.tsx";
import type { LinkPreviewPlayerCard } from "../../../common/linkPreview.ts";

// A PLAYER AT A GLANCE (a link's quick look, see LinkPreview): his face on
// his team's colors with his number, position, age, height and contract,
// his ratings, then his line across.

const LABELS: Record<string, string> = {
	pts: "PTS",
	trb: "TRB",
	ast: "AST",
	per: "PER",
	tsp: "TS%",
};

const statsLabel = (p: LinkPreviewPlayerCard) => {
	const college = p.statsLevel === "college" ? " college" : "";
	if (p.type === "career") {
		return `Career${college}`;
	}
	return `${p.season}${college}`;
};

export const PlayerCard = ({ p }: { p: LinkPreviewPlayerCard }) => {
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
						{p.tid !== undefined && p.tid >= 0 ? (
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
						{p.age !== undefined ? `${p.age} yo` : null}
						{p.hgt !== undefined ? (
							<>
								{p.age !== undefined ? " · " : null}
								<Height inches={p.hgt} />
							</>
						) : null}
					</div>
				</div>
				{p.ovr !== undefined ? (
					<div className="lp-band-nums">
						<div className="lp-band-num">
							<div className="lp-band-num-value">{p.ovr}</div>
							<div className="lp-band-num-label">Ovr</div>
						</div>
						{p.pot !== undefined ? (
							<div className="lp-band-num">
								<div className="lp-band-num-value">{p.pot}</div>
								<div className="lp-band-num-label">Pot</div>
							</div>
						) : null}
					</div>
				) : null}
			</div>
			{p.skills.length > 0 || p.injury || p.status ? (
				<div className="lp-player-tags">
					{p.status ? <span className="lp-status-text">{p.status}</span> : null}
					{p.injury ? (
						<span className="lp-injury">
							<InjuryBadge injury={p.injury} /> {p.injury.type}
						</span>
					) : null}
					<SkillsBlock className="lp-skills" skills={p.skills} />
				</div>
			) : null}
			{p.stats.length > 0 ? (
				<div className="lp-stats">
					<div className="lp-stat lp-stat-season">
						<div className="lp-stat-label">Stats</div>
						<div className="lp-stat-value">{statsLabel(p)}</div>
					</div>
					{p.stats.map(({ key, value }) =>
						typeof value === "string" ? (
							<div key={key} className="lp-stat lp-stat-text">
								{value}
							</div>
						) : (
							<div key={key} className="lp-stat">
								<div className="lp-stat-label">{LABELS[key] ?? key}</div>
								<div className="lp-stat-value">
									{helpers.roundStat(value, key)}
								</div>
							</div>
						),
					)}
				</div>
			) : null}
		</>
	);
};
