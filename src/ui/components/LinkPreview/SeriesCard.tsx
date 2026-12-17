import clsx from "clsx";
import { TeamLogoInline } from "../TeamLogoInline.tsx";
import { RankTag } from "../SchoolRank.tsx";
import { bannerColors, matchupVars } from "../TeamBanner.tsx";
import { PlayerLine, ScoreLine } from "./parts.tsx";
import type { LinkPreviewSeriesCard } from "../../../common/linkPreview.ts";

// Where it stands: "BOS wins 4-2", "BOS leads 3-1", "Tied 2-2".
const standing = (s: LinkPreviewSeriesCard) => {
	const [a, b] = s.teams;
	if (a.won === b.won) {
		return a.won === 0 ? "To start" : `Tied ${a.won}-${b.won}`;
	}
	const [lead, trail] = a.won > b.won ? [a, b] : [b, a];
	return `${lead.abbrev} ${lead.won >= s.numGamesToWin ? "wins" : "leads"} ${lead.won}-${trail.won}`;
};

// A PLAYOFF SERIES AT A GLANCE (a link's quick look, see LinkPreview): both
// sides on their colors with the games each has won, its games a line each,
// then each side's best two in it.
export const SeriesCard = ({ s }: { s: LinkPreviewSeriesCard }) => {
	const { teams } = s;
	const over = teams.some((t) => t.won >= s.numGamesToWin);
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
					<div className="lp-mid-when">{standing(s)}</div>
				</div>
			</div>
			{s.games.length > 0 ? (
				<div className="lp-scores lp-scores-labeled">
					{s.games.map((game, i) => (
						<ScoreLine key={game.gid ?? `g${i}`} game={game} />
					))}
				</div>
			) : null}
			{s.players[0].length + s.players[1].length > 0 ? (
				<div className="lp-cols">
					{s.players.map((players, i) => (
						<div key={i} className="lp-col">
							{players.map((p) => (
								<PlayerLine key={p.pid} p={p} season={s.season} averages />
							))}
						</div>
					))}
				</div>
			) : null}
		</>
	);
};
