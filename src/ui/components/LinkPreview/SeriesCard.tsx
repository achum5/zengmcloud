import clsx from "clsx";
import { TeamLogoInline } from "../TeamLogoInline.tsx";
import { RankTag } from "../SchoolRank.tsx";
import { bannerColors, matchupVars } from "../TeamBanner.tsx";
import { ScoreLine } from "./parts.tsx";
import {
	Leaders,
	TeamStats,
	seriesStatus,
} from "../../views/PlayoffSeries.tsx";
import type { LinkPreviewSeriesCard } from "../../../common/linkPreview.ts";

// A PLAYOFF SERIES AT A GLANCE (a link's quick look, see LinkPreview): both
// sides on their colors as the page has them (away left, home right) with
// the games each has won, its games a line each, then the page's own Series
// leaders and Team stats.
export const SeriesCard = ({ s }: { s: LinkPreviewSeriesCard }) => {
	const [home, away] = s.teams;
	const sides = [away, home];
	const over = s.teams.some((t) => t.won >= s.numGamesToWin);
	return (
		<>
			<div
				className="lp-band lp-band-2"
				style={matchupVars(away.colors, home.colors)}
			>
				{sides.map((t, i) => (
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
							<div className="lp-side-abbrev">
								<RankTag rank={undefined} seed={t.seed} />
								{t.abbrev}
							</div>
							<div className="lp-side-sub">{t.record}</div>
						</div>
						<div
							className={clsx(
								"lp-big",
								over && t.won < s.numGamesToWin && "lp-big-lost",
							)}
						>
							{t.won}
						</div>
					</div>
				))}
				<div className="lp-mid" style={{ order: 1 }}>
					<div className="lp-mid-status">{s.label}</div>
					<div className="lp-mid-when">
						{seriesStatus(s.teams, s.numGamesToWin)}
					</div>
				</div>
			</div>
			{s.games.length > 0 ? (
				<div className="lp-scores">
					{s.games.map((game, i) => (
						<ScoreLine key={game.gid ?? `g${i}`} game={game} />
					))}
				</div>
			) : null}
			{s.page.players.length > 0 ? (
				<div className="lp-player-body lp-page lp-rail">
					<div className="row">
						<div>
							<Leaders
								linked={false}
								players={s.page.players}
								season={s.season}
								teams={s.page.teams}
							/>
						</div>
						<div>
							<TeamStats totals={s.page.totals} teams={s.page.teams} />
						</div>
					</div>
				</div>
			) : null}
		</>
	);
};
