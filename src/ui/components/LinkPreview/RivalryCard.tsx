import { TeamLogoInline } from "../TeamLogoInline.tsx";
import { bannerColors, matchupVars } from "../TeamBanner.tsx";
import { ScoreLine } from "./parts.tsx";
import type { LinkPreviewRivalryCard } from "../../../common/linkPreview.ts";

// TWO TEAMS ALL TIME (a link's quick look, see LinkPreview): both on their
// colors with their wins against each other, their playoff series, then
// their latest games.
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
			<div className="lp-line">
				{r.numSeries === 0
					? r.college
						? "Never met in a tournament"
						: "Never met in the playoffs"
					: r.college
						? `Tournament games: ${a.abbrev} ${a.seriesWon}, ${b.abbrev} ${b.seriesWon}`
						: `Playoff series: ${a.abbrev} ${a.seriesWon}, ${b.abbrev} ${b.seriesWon}`}
			</div>
			{r.games.length > 0 ? (
				<div className="lp-scores lp-scores-labeled">
					{r.games.map((game, i) => (
						<ScoreLine key={game.gid ?? i} game={game} />
					))}
				</div>
			) : null}
		</>
	);
};
