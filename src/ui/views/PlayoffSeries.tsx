import clsx from "clsx";
import { useState, type CSSProperties, type ReactNode } from "react";
import useTitleBar from "../hooks/useTitleBar.tsx";
import type { View } from "../../common/types.ts";
import { helpers } from "../util/helpers.ts";
import { useLocal } from "../util/local.ts";
import { formatGameDate } from "../../common/calendarDates.ts";
import { GameCard } from "../components/LeagueHub/GameCard.tsx";
import { UpcomingCard } from "../components/LeagueHub/UpcomingCard.tsx";
import { useGameActions } from "../components/LeagueHub/useGameActions.ts";
import { LiveGameStatus } from "../components/LiveGames.tsx";
import { ScoreBox } from "../components/ScoreBox/index.tsx";
import { SimHereButton } from "../components/SimHereButton.tsx";
import { RailCard } from "../components/LeagueHub/HubRail.tsx";
import { GameNote } from "../components/GameNote.tsx";
import { buildRecapLinksForGame } from "../util/linkifyRecap.ts";
import { bannerColors } from "../components/TeamBanner.tsx";
import { useLogoOnColor } from "../util/logoOnColor.ts";
import { usePlayerFace } from "../util/playerFaces.ts";
import { PlayerPicture } from "../components/PlayerPicture.tsx";
import { getCols } from "../../common/getCols.ts";
import {
	DataTable,
	type DataTableRow,
} from "../components/DataTable/index.tsx";
import { getResponsiveValue } from "../components/Dropdown.tsx";
import { dropdownOptions } from "../hooks/useDropdownOptions.tsx";
import { wrappedStatGameHigh } from "./PlayerStats.tsx";
import { wrappedPlayerNameLabels } from "../components/PlayerNameLabels.tsx";
import type {
	SeriesPlayer,
	SeriesTeamTotals,
} from "../../worker/views/playoffSeries.ts";
import type { SeriesTable } from "../../worker/views/playoffSeriesTables.ts";

// ONE PLAYOFF SERIES, as NBA.com and ESPN show one: the two teams and where
// it stands across the top, then every game (the card and the recap the
// Daily Schedule gives it) and the ones still to come, with who led it, the
// teams side by side, the regular season between them and their playoff
// history down the side, and everybody's averages under it all.

type Props = View<"playoffSeries">;
type SeriesTeam = Props["teams"][number];

// (On its team's color, `on`: kept in sight there - see logoOnColor.ts.)
const Logo = ({
	url,
	size,
	on,
}: {
	url: string | undefined;
	size: number;
	on?: string;
}) => {
	const src = useLogoOnColor(url, on);
	return src ? (
		<img
			src={src}
			alt=""
			width={size}
			height={size}
			style={{ objectFit: "contain" }}
		/>
	) : null;
};

const rosterUrl = (t: { abbrev: string; tid: number }, season: number) =>
	helpers.leagueUrl(["roster", `${t.abbrev}_${t.tid}`, season]);

// "BOS leads 3-2", "Series tied 2-2", "BOS wins 4-2" (home first).
export const seriesStatus = (
	teams: readonly [
		{ abbrev: string; won: number },
		{ abbrev: string; won: number },
	],
	numGamesToWin: number,
): string | undefined => {
	const [home, away] = teams;
	if (home.won === away.won) {
		return home.won === 0 ? undefined : `Series tied ${home.won}-${away.won}`;
	}
	const [lead, hi, lo] =
		home.won > away.won
			? [home.abbrev, home.won, away.won]
			: [away.abbrev, away.won, home.won];
	return `${lead} ${hi >= numGamesToWin ? "wins" : "leads"} ${hi}-${lo}`;
};

const HeroTeam = ({
	t,
	side,
	season,
	out,
}: {
	t: SeriesTeam;
	side: "away" | "home";
	season: number;
	out: boolean;
}) => {
	const cap = (
		<a
			className={side === "home" ? "ps-cap ps-cap-home" : "ps-cap ps-cap-away"}
			href={rosterUrl(t, season)}
			aria-label={`${t.region} ${t.name}`}
		>
			<Logo
				url={t.imgURL ?? t.imgURLSmall}
				size={64}
				on={bannerColors(t.colors).bg}
			/>
		</a>
	);
	// (Its city and name, too, a link to its page.)
	const words = (
		<a
			className={clsx(
				"ps-team",
				side === "home" ? "ps-team-home" : "ps-team-away",
				{ out },
			)}
			href={rosterUrl(t, season)}
		>
			<div className="ps-team-seed">
				No. {t.seed} · {helpers.formatRecord(t.record)}
			</div>
			<div className="ps-team-region">{t.region}</div>
			<div
				className={clsx("ps-team-name", {
					"ps-team-name-long": t.name.length >= 9,
				})}
			>
				{t.name}
			</div>
		</a>
	);
	const wins = (
		<div
			className={clsx(
				"ps-wins",
				side === "home" ? "ps-wins-home" : "ps-wins-away",
				{ out },
			)}
		>
			{t.won}
		</div>
	);
	// (Each end's logo on the outside, the games won by the middle.)
	return side === "home" ? (
		<>
			{wins}
			{words}
			{cap}
		</>
	) : (
		<>
			{cap}
			{words}
			{wins}
		</>
	);
};

const Hero = ({
	teams,
	season,
	label,
	numGames,
	numGamesToWin,
	nextDate,
}: Pick<Props, "teams" | "season" | "label" | "numGames" | "numGamesToWin"> & {
	nextDate: string | undefined;
}) => {
	const [home, away] = teams;
	const a = bannerColors(away.colors);
	const h = bannerColors(home.colors);
	const status = seriesStatus(teams, numGamesToWin);
	const over = Math.max(home.won, away.won) >= numGamesToWin;
	const bracketUrl = helpers.leagueUrl(["playoffs", season]);
	return (
		<div
			className="ps-hero"
			style={
				{
					"--ps-a-bg": a.bg,
					"--ps-a-fg": a.fg,
					"--ps-a-accent": a.accent,
					"--ps-h-bg": h.bg,
					"--ps-h-fg": h.fg,
					"--ps-h-accent": h.accent,
				} as CSSProperties
			}
		>
			<a className="ps-hero-tag" href={bracketUrl}>
				{season} {label}
			</a>
			<HeroTeam
				t={away}
				side="away"
				season={season}
				out={over && away.won < home.won}
			/>
			<a className="ps-mid" href={bracketUrl}>
				{status ? (
					<div className="ps-status">{status}</div>
				) : (
					<div className="ps-status">
						{nextDate ? `Game 1 · ${formatGameDate(nextDate)}` : "Game 1"}
					</div>
				)}
				<div className="ps-bestof">Best of {numGames}</div>
			</a>
			<HeroTeam
				t={home}
				side="home"
				season={season}
				out={over && home.won < away.won}
			/>
		</div>
	);
};

const UpcomingGames = ({
	upcoming,
	teams,
}: Pick<Props, "upcoming" | "teams">) => {
	const byTid = new Map(teams.map((t) => [t.tid, t]));
	// (On the NBA calendar, the night of each.)
	const dated = upcoming.some((game) => game.date);
	return (
		<ul className={clsx("ps-next", { "ps-next-dated": dated })}>
			{upcoming.map((game) => {
				const host = byTid.get(game.hostTid)!;
				const visitor = teams.find((t) => t.tid !== game.hostTid)!;
				return (
					<li
						key={game.gameNum}
						className={clsx({ "ps-next-maybe": game.ifNecessary })}
					>
						<span className="ps-next-num">Game {game.gameNum}</span>
						{dated ? (
							<span className="ps-next-date">
								{game.date ? formatGameDate(game.date) : null}
							</span>
						) : null}
						<span className="ps-next-where">
							{visitor.abbrev} at
							<Logo url={host.imgURLSmall ?? host.imgURL} size={18} />
							{host.abbrev}
						</span>
						{game.ifNecessary ? (
							<span className="ps-next-if">If necessary</span>
						) : null}
					</li>
				);
			})}
		</ul>
	);
};

const Face = ({ pid, season }: { pid: number; season: number }) => {
	const { lid } = useLocal(["lid"]);
	const face = usePlayerFace(pid, season, lid);
	return (
		<div className="ps-face">
			{face && (face.face || face.imgURL) ? (
				<PlayerPicture
					face={face.face}
					imgURL={face.imgURL}
					colors={face.colors}
					jersey={face.jersey}
					tid={face.tid}
					lazy
					season={season}
				/>
			) : null}
		</div>
	);
};

const lastName = (name: string) => {
	const space = name.indexOf(" ");
	return space > 0 ? name.slice(space + 1) : name;
};

const perGame = (p: SeriesPlayer, key: "pts" | "trb" | "ast") =>
	(key === "trb" ? p.orb + p.drb : p[key]) / Math.max(1, p.gp);

// A leader, to his page (or with no href, not).
const Leader = ({
	children,
	className,
	href,
}: {
	children: ReactNode;
	className: string;
	href: string | undefined;
}) =>
	href ? (
		<a className={className} href={href}>
			{children}
		</a>
	) : (
		<span className={className}>{children}</span>
	);

// Each team's leader in points, rebounds and assists a game (the page's, and
// a series' quick look's, unlinked - see LinkPreview).
export const Leaders = ({
	linked = true,
	players,
	teams,
	season,
}: Pick<Props, "players" | "teams" | "season"> & { linked?: boolean }) => {
	const [home, away] = teams;
	const best = (tid: number, key: "pts" | "trb" | "ast") => {
		let out: SeriesPlayer | undefined;
		for (const p of players) {
			if (p.tid !== tid) {
				continue;
			}
			if (
				!out ||
				perGame(p, key) > perGame(out, key) ||
				(perGame(p, key) === perGame(out, key) && p.min > out.min)
			) {
				out = p;
			}
		}
		return out;
	};
	const Side = ({
		p,
		k,
		side,
	}: {
		p: SeriesPlayer | undefined;
		k: "pts" | "trb" | "ast";
		side: "away" | "home";
	}) =>
		p ? (
			<Leader
				className={clsx(
					"ps-leader",
					side === "home" ? "ps-leader-home" : "ps-leader-away",
				)}
				href={linked ? helpers.leagueUrl(["player", p.pid]) : undefined}
			>
				<Face pid={p.pid} season={season} />
				<span className="ps-leader-words">
					<span className="ps-leader-name">{lastName(p.name)}</span>
					<b className="ps-leader-value">{perGame(p, k).toFixed(1)}</b>
				</span>
			</Leader>
		) : (
			<span />
		);
	return (
		<RailCard title="Series leaders" className="lh-o2">
			<div className="ps-leaders-head">
				<Logo url={away.imgURLSmall ?? away.imgURL} size={22} />
				<span>Per game</span>
				<Logo url={home.imgURLSmall ?? home.imgURL} size={22} />
			</div>
			<ul className="lh-list">
				{(
					[
						["pts", "PTS"],
						["trb", "REB"],
						["ast", "AST"],
					] as const
				).map(([k, label]) => (
					<li key={k} className="ps-leaders-row">
						<Side p={best(away.tid, k)} k={k} side="away" />
						<span className="ps-leaders-label">{label}</span>
						<Side p={best(home.tid, k)} k={k} side="home" />
					</li>
				))}
			</ul>
		</RailCard>
	);
};

// Two teams side by side (home first), per game: a series' games, or an
// upcoming game's two teams' seasons (its quick look, see LinkPreview).
export type CompareTeam = {
	abbrev: string;
	imgURL?: string;
	imgURLSmall?: string;
	tid: number;
};

// (bare: the table alone, no card around it or logos in its head - an
// upcoming game's quick look, whose band has them.)
export const TeamStats = ({
	bare,
	totals,
	teams,
}: {
	bare?: boolean;
	totals: (SeriesTeamTotals | undefined)[];
	teams: readonly [CompareTeam, CompareTeam];
}) => {
	const [home, away] = teams;
	const [h, a] = totals;
	if (!h || !a) {
		return null;
	}
	const g = (t: SeriesTeamTotals, value: number) => value / Math.max(1, t.gp);
	const rows: [string, (t: SeriesTeamTotals) => number, number, boolean][] = [
		["Points", (t) => g(t, t.pts), 1, true],
		["FG%", (t) => (t.fga ? (100 * t.fg) / t.fga : 0), 1, true],
		["3P%", (t) => (t.tpa ? (100 * t.tp) / t.tpa : 0), 1, true],
		["FT%", (t) => (t.fta ? (100 * t.ft) / t.fta : 0), 1, true],
		["Rebounds", (t) => g(t, t.orb + t.drb), 1, true],
		["Assists", (t) => g(t, t.ast), 1, true],
		["Turnovers", (t) => g(t, t.tov), 1, false],
		["Steals", (t) => g(t, t.stl), 1, true],
		["Blocks", (t) => g(t, t.blk), 1, true],
	];
	const table = (
		<table className="ps-compare">
			<thead>
				<tr>
					<th>
						{bare ? null : (
							<>
								<Logo url={away.imgURLSmall ?? away.imgURL} size={18} />{" "}
							</>
						)}
						{away.abbrev}
					</th>
					<th className="ps-compare-label">Per game</th>
					<th>
						{home.abbrev}
						{bare ? null : (
							<>
								{" "}
								<Logo url={home.imgURLSmall ?? home.imgURL} size={18} />
							</>
						)}
					</th>
				</tr>
			</thead>
			<tbody>
				{rows.map(([label, f, digits, higherBetter]) => {
					const av = f(a);
					const hv = f(h);
					const aBetter = higherBetter ? av > hv : av < hv;
					const hBetter = higherBetter ? hv > av : hv < av;
					return (
						<tr key={label}>
							<td className={clsx({ "fw-bold": aBetter })}>
								{av.toFixed(digits)}
							</td>
							<td className="ps-compare-label">{label}</td>
							<td className={clsx({ "fw-bold": hBetter })}>
								{hv.toFixed(digits)}
							</td>
						</tr>
					);
				})}
			</tbody>
		</table>
	);
	return bare ? (
		table
	) : (
		<RailCard title="Team stats" className="lh-o3">
			{table}
		</RailCard>
	);
};

// (The page's, and an upcoming game's quick look's, unlinked.)
export const RegularSeason = ({
	linked = true,
	meetings,
	seasonRecord,
	teams,
	season,
}: Pick<Props, "meetings" | "seasonRecord" | "season"> & {
	linked?: boolean;
	teams: readonly [CompareTeam, CompareTeam];
}) => {
	const [home, away] = teams;
	const byTid = new Map(teams.map((t) => [t.tid, t]));
	if (!seasonRecord && meetings.length === 0) {
		return null;
	}
	let record: ReactNode = null;
	if (seasonRecord) {
		const { won, lost, tied } = seasonRecord;
		const tie = tied > 0 ? `-${tied}` : "";
		record =
			won === lost
				? `Split ${won}-${lost}${tie}`
				: won > lost
					? `${home.abbrev} ${won}-${lost}${tie}`
					: `${away.abbrev} ${lost}-${won}${tie}`;
	}
	return (
		<RailCard
			title="Regular season"
			className="lh-o4"
			more={
				linked
					? {
							href: helpers.leagueUrl([
								"rivalry",
								`${home.abbrev}_${home.tid}`,
								`${away.abbrev}_${away.tid}`,
							]),
							text: "All-time",
						}
					: undefined
			}
		>
			{record ? <div className="ps-record">{record}</div> : null}
			{meetings.length > 0 ? (
				<ul className="lh-list">
					{meetings.map((game) => {
						const [t0, t1] = game.teams;
						const h = byTid.get(t0.tid)!;
						const v = byTid.get(t1.tid)!;
						const ot = helpers.overtimeText(game.overtimes, game.numPeriods);
						return (
							<li key={game.gid} className="ps-meeting">
								<Leader
									className="ps-meeting-game"
									href={
										linked
											? helpers.leagueUrl([
													"game_log",
													`${h.abbrev}_${h.tid}`,
													season,
													game.gid,
												])
											: undefined
									}
								>
									<span className="ps-meeting-when">
										{game.date
											? formatGameDate(game.date, "monthDay")
											: `Day ${game.day}`}
									</span>
									<span className={clsx({ "fw-bold": game.winner === 1 })}>
										{v.abbrev} {t1.pts}
									</span>
									<span className="text-body-secondary">at</span>
									<span className={clsx({ "fw-bold": game.winner === 0 })}>
										{h.abbrev} {t0.pts}
									</span>
									{ot ? (
										<span className="text-body-secondary">{ot}</span>
									) : null}
								</Leader>
							</li>
						);
					})}
				</ul>
			) : null}
		</RailCard>
	);
};

const PlayoffHistory = ({
	pastMeetings,
	teams,
}: Pick<Props, "pastMeetings" | "teams">) => {
	if (pastMeetings.length === 0) {
		return null;
	}
	const [home, away] = teams;
	return (
		<RailCard title="Playoff history" className="lh-o5">
			<ul className="lh-list">
				{pastMeetings.map((m) => (
					<li key={m.season} className="ps-history">
						<a
							href={helpers.leagueUrl([
								"playoff_series",
								m.season,
								`${m.abbrevs[home.tid]}_${home.tid}`,
								`${m.abbrevs[away.tid]}_${away.tid}`,
							])}
						>
							<span className="ps-history-season">{m.season}</span>
							<span className="ps-history-round">{m.label}</span>
							<span className="ps-history-result">
								{m.winnerTid === undefined
									? `${m.won}-${m.lost}`
									: `${m.abbrevs[m.winnerTid]} ${m.won}-${m.lost}`}
							</span>
						</a>
					</li>
				))}
			</ul>
		</RailCard>
	);
};

// Each table Player Stats has, on a menu over each team's.
const STAT_TYPES = dropdownOptions.statTypesAdv.map((option) => ({
	key: String(option.key),
	label: getResponsiveValue(option.label, Infinity),
}));

const TeamTable = ({
	t,
	tables,
	season,
}: {
	t: SeriesTeam;
	tables: Record<string, SeriesTable>;
	season: number;
}) => {
	const [statType, setStatType] = useState("perGame");
	const table = tables[statType] ?? tables.perGame;
	if (!table) {
		return null;
	}
	const { stats, players } = table;

	const cols = getCols([
		"Name",
		"Pos",
		...stats.map(
			(stat) => `stat:${stat.endsWith("Max") ? stat.replace("Max", "") : stat}`,
		),
	]);
	if (statType === "shotLocations") {
		cols.at(-7)!.title = "M";
		cols.at(-6)!.title = "A";
		cols.at(-5)!.title = "%";
	}
	// (Player Stats' leading columns are Name, Pos, Age, YOE and Team; here
	// just the first two.)
	const superCols = table.superCols?.map((col, i) =>
		i === 0 ? { ...col, colspan: col.colspan - 3 } : col,
	);

	const rows: DataTableRow<"player">[] = players.map((p) => ({
		key: p.pid,
		metadata: {
			type: "player",
			pid: p.pid,
			season,
			playoffs: "playoffs",
		},
		data: [
			wrappedPlayerNameLabels({
				pid: p.pid,
				injury: p.injury,
				season,
				defaultWatch: p.watch,
				firstName: p.firstName,
				lastName: p.lastName,
			}),
			p.pos,
			...stats.map((stat) => wrappedStatGameHigh(p.stats, stat, statType)),
		],
	}));

	// Minutes first, like the series' own table always was.
	const minCol = stats.findIndex((stat) => stat === "min" || stat === "minMax");

	return (
		<section className="ps-players-team">
			<div className="ps-players-head">
				<h2 className="lh-section-title">
					<a href={rosterUrl(t, season)}>
						<Logo url={t.imgURLSmall ?? t.imgURL} size={24} /> {t.region}{" "}
						{t.name}
					</a>
				</h2>
				<select
					className="form-select form-select-sm ps-stat-type"
					aria-label="Stats"
					value={statType}
					onChange={(event) => {
						setStatType(event.target.value);
					}}
				>
					{STAT_TYPES.map((option) => (
						<option key={option.key} value={option.key}>
							{option.label}
						</option>
					))}
				</select>
			</div>
			<DataTable
				key={statType}
				cols={cols}
				defaultSort={[minCol >= 0 ? 2 + minCol : cols.length - 1, "desc"]}
				defaultStickyCols={1}
				name={`PlayoffSeries${statType}`}
				rows={rows}
				superCols={superCols}
			/>
		</section>
	);
};

const PlayerTables = ({
	playerTables,
	teams,
	season,
}: Pick<Props, "playerTables" | "teams" | "season">) => {
	// (Away first, as everywhere on the page.)
	const sides = [
		[teams[1], playerTables[1]],
		[teams[0], playerTables[0]],
	] as const;
	return (
		<div className="lh-o6 ps-players">
			{sides.map(([t, tables]) =>
				tables ? (
					<TeamTable key={t.tid} t={t} tables={tables} season={season} />
				) : null,
			)}
		</div>
	);
};

// TODAY'S GAME OF IT, as the Daily Schedule shows it: its card, to watch or
// sim from here where this device can (Sim here, where somebody else is in
// charge of simming); being played live, LIVE and its score as it stands.
const TodayGame = ({ today }: { today: NonNullable<Props["today"]> }) => {
	const { game, players, ownGameSimCutoffSeconds } = today;
	const { cardActions, isLive, liveAction, liveGameByGid } = useGameActions(
		ownGameSimCutoffSeconds,
	);
	const live = isLive(game);
	return (
		<div className="lh-game">
			{game.date ? (
				<div className="ps-game-date">{formatGameDate(game.date, "long")}</div>
			) : null}
			{live ? (
				<>
					<ScoreBox
						className="lh-box"
						game={{
							gid: game.gid,
							national: game.national,
							season: game.season,
							spread: game.spread,
							teams: game.teams,
						}}
						livePts={liveGameByGid.get(game.gid)?.score?.pts}
						playersUpcoming={players}
						actions={[liveAction(game.gid)]}
					/>
					<LiveGameStatus className="mt-1" gid={game.gid} />
				</>
			) : (
				<UpcomingCard
					game={game}
					players={players}
					when="Today"
					actions={cardActions(game)}
					seriesLink={false}
				/>
			)}
			<SimHereButton className="btn btn-primary btn-sm mt-2" />
		</div>
	);
};

const PlayoffSeries = ({
	boxScoresDeleted,
	label,
	meetings,
	numGames,
	numGamesToWin,
	pastMeetings,
	playedGames,
	playerTables,
	players,
	season,
	seriesKey,
	seasonRecord,
	seriesOptions,
	teams,
	today,
	totals,
	upcoming,
}: Props) => {
	// Any series, any season: the season, then the series in it. (Another
	// season keeps these two teams; the page goes to a series of theirs that
	// year if they didn't meet.)
	useTitleBar({
		title: "Series",
		jumpTo: true,
		jumpToSeason: season,
		dropdown: {
			fields: [
				{
					key: "season",
					options: { type: "seasons" },
					value: season,
					// (Even in a league's first season.)
					alwaysShow: true,
				},
				{
					key: "series",
					label: "Series",
					options: seriesOptions.map(({ key, label }) => ({ key, label })),
					value: seriesKey,
				},
			],
			urlOverride: (values) => {
				const pick =
					seriesOptions.find((option) => option.key === values.series) ??
					seriesOptions.find((option) => option.key === seriesKey);
				return [
					"playoff_series",
					values.season,
					pick?.home ?? `${teams[0].abbrev}_${teams[0].tid}`,
					pick?.away ?? `${teams[1].abbrev}_${teams[1].tid}`,
				];
			},
		},
	});
	const { teamInfoCache } = useLocal(["teamInfoCache"]);
	const nextDate = upcoming[0]?.date;
	// (Today's game on its card, not in the list.)
	const later = today ? upcoming.slice(1) : upcoming;

	return (
		<>
			<Hero
				teams={teams}
				season={season}
				label={label}
				numGames={numGames}
				numGamesToWin={numGamesToWin}
				nextDate={nextDate}
			/>
			<div className="lh-grid ps-grid">
				<div className="lh-main">
					{playedGames.length > 0 || upcoming.length > 0 ? (
						<section className="lh-o1">
							{playedGames.length > 0 || today ? (
								<div className="lh-games lh-finals">
									{playedGames.map((game) => (
										<div className="lh-game" key={game.gid}>
											{game.date ? (
												<div className="ps-game-date">
													{formatGameDate(game.date, "long")}
												</div>
											) : null}
											<div
												className={
													game.note ? "daily-game-with-note" : "daily-game"
												}
											>
												<GameCard game={game} seriesLink={false}>
													{game.note ? (
														<GameNote
															gid={game.gid}
															note={game.note}
															links={buildRecapLinksForGame(
																game,
																(tid) => teamInfoCache[tid],
																teamInfoCache,
															)}
														/>
													) : null}
												</GameCard>
											</div>
										</div>
									))}
									{today ? <TodayGame today={today} /> : null}
								</div>
							) : null}
							{later.length > 0 ? (
								<UpcomingGames upcoming={later} teams={teams} />
							) : null}
						</section>
					) : null}
					{boxScoresDeleted ? (
						<p className="lh-o1 text-body-secondary mb-0">
							Box scores from this series weren't kept.
						</p>
					) : null}
				</div>
				<div className="lh-rail">
					{players.length > 0 ? (
						<Leaders players={players} teams={teams} season={season} />
					) : null}
					<TeamStats totals={totals} teams={teams} />
					<RegularSeason
						meetings={meetings}
						seasonRecord={seasonRecord}
						teams={teams}
						season={season}
					/>
					<PlayoffHistory pastMeetings={pastMeetings} teams={teams} />
				</div>
			</div>
			<PlayerTables playerTables={playerTables} teams={teams} season={season} />
		</>
	);
};

export default PlayoffSeries;
