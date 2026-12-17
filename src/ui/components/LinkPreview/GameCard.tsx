import clsx from "clsx";
import { helpers } from "../../util/helpers.ts";
import { TeamLogoInline } from "../TeamLogoInline.tsx";
import { RankTag } from "../SchoolRank.tsx";
import { bannerColors, matchupVars } from "../TeamBanner.tsx";
import { formatGameDate } from "../../../common/calendarDates.ts";
import { PlayerLine } from "./parts.tsx";
import type {
	LinkPreviewGame,
	LinkPreviewTeam,
} from "../../../common/linkPreview.ts";

// A GAME AT A GLANCE (a link's quick look, see LinkPreview), laid out like
// the box score's banner: each side in its colors, its score by the split,
// Final or the time in the middle; under it the score by period (or the
// line), then each side's best three side by side, with their lines - or
// before tip-off their averages.

const record = (t: LinkPreviewTeam, playoffs: boolean | undefined) =>
	t.playoffs && playoffs
		? `${t.playoffs.won}-${t.playoffs.lost}`
		: t.won === undefined || t.lost === undefined
			? undefined
			: helpers.formatTeamRecord({ ...t, won: t.won, lost: t.lost });

// The favorite's line, "PHO -7", or a pick'em's, "PK".
const lineText = (game: LinkPreviewGame) => {
	if (game.spread === undefined) {
		return undefined;
	}
	if (game.spread === 0) {
		return "PK";
	}
	const favorite = game.teams[game.spread > 0 ? 0 : 1];
	return `${favorite.abbrev} -${Math.abs(game.spread).toLocaleString("en-US", {
		maximumFractionDigits: 1,
	})}`;
};

const periodLabel = (i: number, numPeriods: number) =>
	i < numPeriods
		? String(i + 1)
		: `${i - numPeriods > 0 ? i - numPeriods + 1 : ""}OT`;

const Side = ({
	t,
	i,
	game,
	lost,
}: {
	t: LinkPreviewTeam;
	i: 0 | 1;
	game: LinkPreviewGame;
	lost: boolean;
}) => (
	// (Its class written out whole: the production build keeps only the
	// class names it finds in the code as they are.)
	<div className={i === 0 ? "lp-side lp-side-0" : "lp-side lp-side-1"}>
		<TeamLogoInline
			imgURL={t.imgURL}
			imgURLSmall={t.imgURLSmall}
			includePlaceholderIfNoLogo
			on={bannerColors(t.colors).bg}
			size={30}
		/>
		<div className="lp-side-words">
			<div className="lp-side-abbrev">
				<RankTag rank={t.rank} seed={t.playoffs?.seed} />
				{t.abbrev}
			</div>
			<div className="lp-side-sub">{record(t, game.playoffs)}</div>
		</div>
		{game.status === "final" ? (
			<div className={clsx("lp-big", lost && "lp-big-lost")}>{t.pts}</div>
		) : null}
	</div>
);

export const GameCard = ({
	game,
	simTime,
}: {
	game: LinkPreviewGame;
	simTime?: string;
}) => {
	const final = game.status === "final";
	// Away left, home right, as the box score's banner.
	const [away, home] = [game.teams[1], game.teams[0]];
	const rows = [away, home];
	const periods = final
		? Math.max(...rows.map((t) => t.ptsQtrs?.length ?? 0))
		: 0;
	const winnerPts = final ? Math.max(...rows.map((t) => t.pts ?? 0)) : 0;
	const upcoming = game.status === "upcoming";
	const when = game.date
		? formatGameDate(game.date, upcoming ? "short" : "withYear")
		: game.day !== undefined
			? `Day ${game.day}`
			: String(game.season);
	const line = lineText(game);
	const showPlayers = rows.some((t) => t.players.length > 0);

	return (
		<>
			<div
				className="lp-band lp-band-2"
				style={matchupVars(away.colors, home.colors)}
			>
				<Side
					t={away}
					i={0}
					game={game}
					lost={final && away.pts !== winnerPts}
				/>
				<div className="lp-mid">
					<div className="lp-mid-status">
						{final
							? `Final${game.overtime ? `/${game.overtime}` : ""}`
							: game.status === "live"
								? "Live"
								: when}
					</div>
					{/* (Before tip-off, the day's sim time, when it has one.) */}
					{upcoming ? (
						simTime ? (
							<div className="lp-mid-when">{simTime}</div>
						) : null
					) : (
						<div className="lp-mid-when">{when}</div>
					)}
				</div>
				<Side
					t={home}
					i={1}
					game={game}
					lost={final && home.pts !== winnerPts}
				/>
			</div>
			{final && periods > 0 ? (
				<table className="lp-linescore">
					<thead>
						<tr>
							<th />
							{Array.from({ length: periods }, (_, i) => (
								<th key={i}>{periodLabel(i, game.numPeriods)}</th>
							))}
							<th>T</th>
						</tr>
					</thead>
					<tbody>
						{rows.map((t) => (
							<tr key={t.tid}>
								<td>{t.abbrev}</td>
								{Array.from({ length: periods }, (_, i) => (
									<td key={i}>{t.ptsQtrs?.[i] ?? ""}</td>
								))}
								<td className="lp-linescore-t">{t.pts}</td>
							</tr>
						))}
					</tbody>
				</table>
			) : null}
			{!final && (line || game.total !== undefined || game.network) ? (
				<div className="lp-line">
					{[
						line,
						game.total !== undefined ? `O/U ${game.total}` : undefined,
						game.network,
					]
						.filter(Boolean)
						.join(" · ")}
				</div>
			) : null}
			{showPlayers ? (
				<div className="lp-cols">
					{rows.map((t) => (
						<div key={t.tid} className="lp-col">
							{t.players.map((p) => (
								<PlayerLine
									key={p.pid}
									p={p}
									season={game.season}
									averages={!final}
								/>
							))}
						</div>
					))}
				</div>
			) : null}
		</>
	);
};
