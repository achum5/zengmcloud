import clsx from "clsx";
import { Fragment } from "react";
import { helpers } from "../../util/helpers.ts";
import { useLocal } from "../../util/local.ts";
import { TeamLogoInline } from "../TeamLogoInline.tsx";
import { RankTag } from "../SchoolRank.tsx";
import { Excitement } from "../Excitement.tsx";
import { NationalTag } from "../NationalTag.tsx";
import { bannerColors, matchupVars } from "../TeamBanner.tsx";
import { formatGameDate } from "../../../common/calendarDates.ts";
import { Face, InjuryBadge, shortName } from "./parts.tsx";
import { RegularSeason, TeamStats } from "../../views/PlayoffSeries.tsx";
import { getCols } from "../../../common/getCols.ts";
import { FourFactors } from "../BoxScoreWrapper.tsx";
import { formatBoxScoreStat } from "../BoxScoreRow.basketball.tsx";
import { PlayerNameLabels } from "../PlayerNameLabels.tsx";
import {
	GAME_BOX_ROWS,
	type LinkPreviewGame,
	type LinkPreviewTeam,
} from "../../../common/linkPreview.ts";
import type { LiveBox } from "../../../common/types.ts";
import { orderBy } from "../../../common/utils.ts";
import { statusLines } from "../../../common/liveGameStatus.ts";
import {
	useLiveBox,
	useLiveGame,
	useLiveGoingIn,
} from "../../hooks/useLiveGames.ts";

// A GAME AT A GLANCE (a link's quick look, see LinkPreview), laid out like
// the box score's banner: each side in its colors, its score by the split,
// Final or the time in the middle. Played: under it the box score's own
// score by period and Four Factors, then each side's box score rows for its
// best by Game Score, the page's first columns. Being played live: the same,
// as it stands, kept up as the game goes on, the period and clock and the live
// spread in the middle. To come: each side's line
// where its score will be and the total under the time, then each side's
// five a line a man, 1 to 5, at its end, the two seasons per game between
// them, and the season series under it all.

// The box score's columns, in its order, as many as a card has room for
// (a phone's drops Game Score and minutes).
const BOX_STATS = ["gmsc", "min", "pts", "trb", "ast", "fg", "tp", "ft"];
const BOX_PHONE_HIDES = new Set(["gmsc", "min"]);
const BOX_SHOTS = new Set(["fg", "tp", "ft"]);
// (Asked for as a card is drawn: these are basketball's, and football, which
// has the same pages, has no such columns to find while it loads.)
const boxCol = (stat: string) =>
	getCols([`stat:${stat}`], {
		"stat:fg": { desc: "Field Goals" },
		"stat:tp": { desc: "Three Pointers" },
		"stat:ft": { desc: "Free Throws" },
	})[0]!;

// (A game with only some of its box score kept as it went: only those.)
const BOX_KEPT: Record<LiveBox["kept"], string[]> = {
	all: BOX_STATS,
	some: ["min", "pts", "trb", "ast"],
	pts: ["min", "pts"],
};

const BoxTable = ({
	t,
	season,
	kept = "all",
}: {
	t: LinkPreviewTeam;
	season: number;
	kept?: LiveBox["kept"];
}) => (
	<table className="table table-sm table-borderless mb-0 lp-table">
		<thead>
			<tr>
				<th>{t.abbrev}</th>
				<th>Pos</th>
				{BOX_KEPT[kept].map((stat) => {
					const col = boxCol(stat);
					return (
						<th
							key={stat}
							className={clsx(
								BOX_PHONE_HIDES.has(stat) && "lp-phone-hide",
								// (Made-attempted, "13-21", and minutes, "38:47": wider.)
								BOX_SHOTS.has(stat) && "lp-box-shot",
								stat === "min" && "lp-box-min",
							)}
							title={col.desc}
						>
							{col.title}
						</th>
					);
				})}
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
					{BOX_KEPT[kept].map((stat) => (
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

// A side's line as the sportsbook shows it: the favorite's "-7", the
// other's "+7", a pick'em's "PK". (The spread is from home's side, positive
// with home favored.)
const sideLine = (spread: number, home: boolean) => {
	const line = home ? -spread : spread;
	if (line === 0) {
		return "PK";
	}
	// (A minus sign, not a hyphen: as wide as the plus, big on the band.)
	return `${line > 0 ? "+" : "\u2212"}${Math.abs(line).toLocaleString("en-US", {
		maximumFractionDigits: 1,
	})}`;
};

// A side's five going in, a line a man, 1 to 5: the roster page's columns
// (as the box score's rows on a played game's card). Home's mirrors away's,
// face out, words in (on a phone, where the two are one over the other,
// not).
const FIVE_COLS = [
	"Pos",
	"Ovr",
	"stat:pts",
	"stat:trb",
	"stat:ast",
	"stat:per",
];
const Five = ({
	t,
	home,
	season,
}: {
	t: LinkPreviewTeam;
	home: boolean;
	season: number;
}) => {
	const { challengeNoRatings } = useLocal(["challengeNoRatings"]);
	const keys = challengeNoRatings
		? FIVE_COLS.filter((key) => key !== "Ovr")
		: FIVE_COLS;
	const cols = getCols(keys);
	return (
		// (Its class written out whole - see Side.)
		<div
			className={home ? "lp-five lp-five-home" : "lp-five lp-five-away"}
			style={{
				gridTemplateColumns: `minmax(0, 1fr) repeat(${cols.length}, auto)`,
			}}
		>
			<div className="lp-five-head lp-five-team">{t.abbrev}</div>
			{cols.map((col, i) => (
				<div key={i} className="lp-five-head" title={col.desc}>
					{col.title}
				</div>
			))}
			{t.players.map((p) => (
				<Fragment key={p.pid}>
					<div className="lp-five-man">
						<Face pid={p.pid} season={season} />
						<span className="lp-name">{shortName(p.name)}</span>
						<InjuryBadge injury={p.injury} />
					</div>
					<div className="lp-five-pos">{p.pos}</div>
					{challengeNoRatings ? null : <div>{p.ovr}</div>}
					<div>{helpers.roundStat(p.pts, "pts")}</div>
					<div>{helpers.roundStat(p.trb, "trb")}</div>
					<div>{helpers.roundStat(p.ast, "ast")}</div>
					<div>
						{p.per === undefined ? null : helpers.roundStat(p.per, "per")}
					</div>
				</Fragment>
			))}
		</div>
	);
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
		{t.pts !== undefined ? (
			<div className={clsx("lp-big", lost && "lp-big-lost")}>{t.pts}</div>
		) : game.spread !== undefined ? (
			// (To come: its line where its score will be.)
			<div className="lp-big lp-big-stat lp-side-line">
				{sideLine(game.spread, i === 1)}
				<div className="lp-big-label">Spread</div>
			</div>
		) : null}
	</div>
);

// A side of a game being played live as a played one's is: its score, by
// period, its best so far and its totals.
const LIVE_TOTALS = [
	"fg",
	"fga",
	"tp",
	"tpa",
	"ft",
	"fta",
	"orb",
	"drb",
	"tov",
] as const;
const liveSide = (
	t: LinkPreviewTeam,
	i: 0 | 1,
	pts: number | undefined,
	box: LiveBox | undefined,
): LinkPreviewTeam => {
	const men = box?.teams[i];
	return {
		...t,
		pts,
		ptsQtrs: box?.byPeriod[i],
		box:
			men &&
			orderBy(
				men,
				[
					(p) => (box.kept === "all" ? helpers.gameScore(p) : p.pts),
					(p) => p.min,
				],
				["desc", "desc"],
			).slice(0, GAME_BOX_ROWS),
		totals:
			men && box.kept === "all"
				? Object.fromEntries(
						LIVE_TOTALS.map((stat) => [
							stat,
							men.reduce((sum, p) => sum + p[stat], 0),
						]),
					)
				: undefined,
	};
};

// (It listens to the header's live scores: every second, while it's up.)
const LiveGameCard = ({ game }: { game: LinkPreviewGame }) => {
	const live = useLiveGame(game.gid);
	const goingIn = useLiveGoingIn(game.gid);
	const box = useLiveBox(game.gid, game.liveBox);
	const pts = live?.score?.pts;
	const lines = live ? statusLines(live) : ["Live"];
	return (
		<GameCardBody
			game={{
				...game,
				national: game.national ?? goingIn?.national,
				spread: live?.facts?.spread ?? game.spread,
				teams: [
					liveSide(game.teams[0], 0, pts?.[0], box),
					liveSide(game.teams[1], 1, pts?.[1], box),
				],
			}}
			kept={box?.kept}
			// (The period and the clock on a line; Paused, Delayed under them.)
			status={live && !live.paused && !live.stalled ? [lines.join(" ")] : lines}
		/>
	);
};

export const GameCard = ({
	game,
	simTime,
}: {
	game: LinkPreviewGame;
	simTime?: string;
}) =>
	game.status === "live" ? (
		<LiveGameCard game={game} />
	) : (
		<GameCardBody game={game} simTime={simTime} />
	);

const GameCardBody = ({
	game,
	kept,
	simTime,
	status,
}: {
	game: LinkPreviewGame;
	// Being played live: what its box score has, and where it's at.
	kept?: LiveBox["kept"];
	simTime?: string;
	status?: string[];
}) => {
	const final = game.status === "final";
	// Away left, home right, as the box score's banner.
	const [away, home] = [game.teams[1], game.teams[0]];
	const rows = [away, home];
	const periods = rows.some((t) => t.ptsQtrs)
		? Math.max(
				final ? 0 : game.numPeriods,
				...rows.map((t) => t.ptsQtrs?.length ?? 0),
			)
		: 0;
	const winnerPts = Math.max(...rows.map((t) => t.pts ?? 0));
	const upcoming = game.status === "upcoming";
	const when = game.date
		? formatGameDate(game.date, upcoming ? "short" : "withYear")
		: game.day !== undefined
			? `Day ${game.day}`
			: String(game.season);
	// The favorite's line, "ATL −4.5", or a pick'em's, "PK".
	const favorite =
		final || game.spread === undefined
			? undefined
			: game.spread === 0
				? "PK"
				: `${game.teams[game.spread > 0 ? 0 : 1].abbrev} ${sideLine(Math.abs(game.spread), true)}`;
	const showPlayers = rows.some((t) => t.players.length > 0);
	const showBox = rows.every((t) => t.box);
	const showFactors = rows.every((t) => t.totals);
	const matchup = final ? undefined : game.matchup;
	const bothSeasons = !!matchup?.totals.every(Boolean);
	const met = matchup && (matchup.meetings.length > 0 || matchup.seasonRecord);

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
					lost={away.pts !== undefined && away.pts !== winnerPts}
				/>
				{/* (A national game's network before it, as the live game's
				header has it.) */}
				<div className={game.national ? "lp-mid lp-mid-tv" : "lp-mid"}>
					{game.national ? (
						<NationalTag className="lp-mid-national" tag={game.national} />
					) : null}
					<div className="lp-mid-status">
						{final
							? `Final${game.overtime ? `/${game.overtime}` : ""}`
							: status
								? status[0]
								: when}
					</div>
					{/* (Before tip-off, the day's sim time, when it has one.) */}
					{upcoming ? (
						simTime ? (
							<div className="lp-mid-when">{simTime}</div>
						) : null
					) : status ? (
						status.slice(1).map((line) => (
							<div key={line} className="lp-mid-when">
								{line}
							</div>
						))
					) : (
						<div className="lp-mid-when">{when}</div>
					)}
					{favorite !== undefined || game.total !== undefined || status ? (
						<div className="lp-mid-total">
							{/* (On a phone, the favorite's line here, not by each
							side: no room there.) */}
							{favorite !== undefined ? (
								<span className={status ? undefined : "lp-mid-fav"}>
									{favorite}
									{game.total !== undefined ? " · " : null}
								</span>
							) : null}
							{game.total !== undefined ? `O/U ${game.total}` : null}
							{status ? <Excitement gid={game.gid} /> : null}
						</div>
					) : null}
				</div>
				<Side
					t={home}
					i={1}
					game={game}
					lost={home.pts !== undefined && home.pts !== winnerPts}
				/>
			</div>
			{periods > 0 ? (
				<div className="lp-game-top">
					<table className="lp-linescore">
						<thead>
							<tr>
								<th />
								{Array.from({ length: periods }, (_, i) => (
									<th key={i}>{periodLabel(i, game.numPeriods)}</th>
								))}
								<th title={final ? "Final score" : "Score"}>
									{final ? "F" : "T"}
								</th>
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
					{showFactors ? (
						<FourFactors
							teams={rows.map((t) => ({ ...t.totals, abbrev: t.abbrev }))}
						/>
					) : null}
				</div>
			) : null}
			{showBox ? (
				<div className="lp-player-body lp-box">
					{rows.map((t) => (
						<BoxTable key={t.tid} t={t} season={game.season} kept={kept} />
					))}
				</div>
			) : null}
			{showPlayers ? (
				// (Still to come: each side's five at its end, the two seasons
				// between them; on a phone the fives one over the other, the
				// seasons under them.)
				<div
					className={bothSeasons ? "lp-matchup" : "lp-matchup lp-matchup-fives"}
				>
					<Five t={away} home={false} season={game.season} />
					{bothSeasons ? (
						<div className="lp-matchup-mid">
							<TeamStats bare totals={matchup!.totals} teams={game.teams} />
						</div>
					) : null}
					<Five t={home} home season={game.season} />
				</div>
			) : null}
			{met ? (
				// (Their season series, a line across the foot.)
				<div className="lp-h2h">
					<RegularSeason
						linked={false}
						meetings={matchup.meetings}
						season={game.season}
						seasonRecord={matchup.seasonRecord}
						teams={game.teams}
					/>
				</div>
			) : null}
		</>
	);
};
