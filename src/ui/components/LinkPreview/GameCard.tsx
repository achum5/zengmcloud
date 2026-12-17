import clsx from "clsx";
import { helpers } from "../../util/helpers.ts";
import { TeamLogoInline } from "../TeamLogoInline.tsx";
import { RankTag } from "../SchoolRank.tsx";
import { bannerColors, matchupVars } from "../TeamBanner.tsx";
import { formatGameDate } from "../../../common/calendarDates.ts";
import { PlayerLine } from "./parts.tsx";
import { RegularSeason, TeamStats } from "../../views/PlayoffSeries.tsx";
import { getCols } from "../../../common/getCols.ts";
import { FourFactors } from "../BoxScoreWrapper.tsx";
import { formatBoxScoreStat } from "../BoxScoreRow.basketball.tsx";
import { PlayerNameLabels } from "../PlayerNameLabels.tsx";
import type {
	LinkPreviewGame,
	LinkPreviewTeam,
} from "../../../common/linkPreview.ts";

// A GAME AT A GLANCE (a link's quick look, see LinkPreview), laid out like
// the box score's banner: each side in its colors, its score by the split,
// Final or the time in the middle. Played: under it the box score's own
// score by period and Four Factors, then each side's box score rows for its
// best by Game Score, the page's first columns. To come: the line, then each
// side's best three side by side with their averages.

// The box score's columns, in its order, as many as a card has room for
// (a phone's drops Game Score and minutes).
const BOX_STATS = ["gmsc", "min", "pts", "trb", "ast", "fg", "tp", "ft"];
const BOX_PHONE_HIDES = new Set(["gmsc", "min"]);
const BOX_SHOTS = new Set(["fg", "tp", "ft"]);
const boxCols = getCols(
	BOX_STATS.map((stat) => `stat:${stat}`),
	{
		"stat:fg": { desc: "Field Goals" },
		"stat:tp": { desc: "Three Pointers" },
		"stat:ft": { desc: "Free Throws" },
	},
);

const BoxTable = ({ t, season }: { t: LinkPreviewTeam; season: number }) => (
	<table className="table table-sm table-borderless mb-0 lp-table">
		<thead>
			<tr>
				<th>{t.abbrev}</th>
				<th>Pos</th>
				{boxCols.map((col, i) => (
					<th
						key={i}
						className={clsx(
							BOX_PHONE_HIDES.has(BOX_STATS[i]!) && "lp-phone-hide",
							// (Made-attempted, "13-21", and minutes, "38:47": wider.)
							BOX_SHOTS.has(BOX_STATS[i]!) && "lp-box-shot",
							BOX_STATS[i] === "min" && "lp-box-min",
						)}
						title={col.desc}
					>
						{col.title}
					</th>
				))}
			</tr>
		</thead>
		<tbody>
			{t.box!.map((p) => (
				<tr key={p.pid}>
					<td>
						<PlayerNameLabels
							pid={p.pid}
							legacyName={p.name}
							season={season}
							disableNameLink
							hideRatingsPopover
						/>
					</td>
					<td>{p.pos}</td>
					{BOX_STATS.map((stat) => (
						<td
							key={stat}
							className={
								BOX_PHONE_HIDES.has(stat) ? "lp-phone-hide" : undefined
							}
						>
							{formatBoxScoreStat(p, stat)}
						</td>
					))}
				</tr>
			))}
		</tbody>
	</table>
);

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
	const showBox = final && rows.every((t) => t.box && t.totals);
	const matchup = final ? undefined : game.matchup;
	const bothSeasons = matchup?.totals.every(Boolean);
	const met = matchup && (matchup.meetings.length > 0 || matchup.seasonRecord);
	const mid =
		matchup && (bothSeasons || met) ? (
			<div className="lp-page lp-rail lp-matchup-mid">
				{bothSeasons ? (
					<TeamStats totals={matchup.totals} teams={game.teams} />
				) : null}
				{met ? (
					<RegularSeason
						linked={false}
						meetings={matchup.meetings}
						season={game.season}
						seasonRecord={matchup.seasonRecord}
						teams={game.teams}
					/>
				) : null}
			</div>
		) : null;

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
				<div className="lp-game-top">
					<table className="lp-linescore">
						<thead>
							<tr>
								<th />
								{Array.from({ length: periods }, (_, i) => (
									<th key={i}>{periodLabel(i, game.numPeriods)}</th>
								))}
								<th title="Final score">F</th>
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
					{showBox ? (
						<FourFactors
							teams={rows.map((t) => ({ ...t.totals, abbrev: t.abbrev }))}
						/>
					) : null}
				</div>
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
			{showBox ? (
				<div className="lp-player-body lp-box">
					{rows.map((t) => (
						<BoxTable key={t.tid} t={t} season={game.season} />
					))}
				</div>
			) : null}
			{showPlayers ? (
				// (Still to come: each side's five at its end, the two seasons
				// side by side and the season between them in the middle, as a
				// series' page has them; on a phone, under the fives.)
				<div className={mid ? "lp-cols lp-matchup" : "lp-cols"}>
					{rows.map((t, i) => (
						<div
							key={t.tid}
							// (Home's end mirrors away's: faces out, words in.)
							className={mid && i === 1 ? "lp-col lp-col-home" : "lp-col"}
							style={mid ? { gridArea: i === 0 ? "away" : "home" } : undefined}
						>
							{t.players.map((p) => (
								<PlayerLine
									key={p.pid}
									p={p}
									season={game.season}
									averages={!final}
									showPos={!final}
								/>
							))}
						</div>
					))}
					{mid}
				</div>
			) : null}
		</>
	);
};
