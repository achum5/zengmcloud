import clsx from "clsx";
import type { CSSProperties, ReactNode } from "react";
import useTitleBar from "../hooks/useTitleBar.tsx";
import type { View } from "../../common/types.ts";
import { helpers } from "../util/helpers.ts";
import { formatGameDate } from "../../common/calendarDates.ts";
import { RailCard } from "../components/LeagueHub/HubRail.tsx";
import { bannerColors } from "../components/TeamBanner.tsx";
import { useLogoOnColor } from "../util/logoOnColor.ts";
import getWinner from "../../common/getWinner.ts";
import { collegeTourneyUrlParts } from "../../common/collegePlayoffSeries.ts";

// TWO TEAMS, ALL TIME: who leads the regular season series across the top,
// every playoff meeting, the regular season year by year, the totals side by
// side and their latest games. The top is the playoff series page's, with
// all-time wins where a series' games won go.

type Props = View<"rivalry">;
type RivalryTeam = Props["teams"][number];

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

const teamPart = (t: { abbrev: string; tid: number }) => `${t.abbrev}_${t.tid}`;

const record = (won: number, lost: number, tied: number) =>
	`${won}-${lost}${tied > 0 ? `-${tied}` : ""}`;

const HeroTeam = ({
	college,
	t,
	side,
	wins,
	series,
}: {
	college: boolean;
	t: RivalryTeam;
	side: "away" | "home";
	wins: number;
	series: number;
}) => {
	const cap = (
		<a
			className={side === "home" ? "ps-cap ps-cap-home" : "ps-cap ps-cap-away"}
			href={helpers.leagueUrl(["roster", teamPart(t)])}
			tabIndex={-1}
			aria-hidden="true"
		>
			<Logo
				url={t.imgURL ?? t.imgURLSmall}
				size={64}
				on={bannerColors(t.colors).bg}
			/>
		</a>
	);
	const words = (
		<a
			className={clsx(
				"ps-team",
				side === "home" ? "ps-team-home" : "ps-team-away",
			)}
			href={helpers.leagueUrl(["roster", teamPart(t)])}
		>
			<div className="ps-team-seed">
				{college
					? series === 1
						? "1 postseason win"
						: `${series} postseason wins`
					: series === 1
						? "1 playoff series won"
						: `${series} playoff series won`}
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
	const number = (
		<div
			className={clsx(
				"ps-wins",
				"rv-wins",
				side === "home" ? "ps-wins-home" : "ps-wins-away",
			)}
		>
			{wins}
		</div>
	);
	return side === "home" ? (
		<>
			{number}
			{words}
			{cap}
		</>
	) : (
		<>
			{cap}
			{words}
			{number}
		</>
	);
};

const Hero = ({
	college,
	teams,
	totals,
	since,
}: {
	college: boolean;
	teams: Props["teams"];
	totals: {
		won: number;
		lost: number;
		tied: number;
		series: [number, number];
		// Met in the playoffs (the postseason) at least once.
		met: boolean;
	};
	since: number | undefined;
}) => {
	const [a, b] = teams;
	const ca = bannerColors(a.colors);
	const cb = bannerColors(b.colors);
	const { won, lost, tied } = totals;
	const status =
		won + lost + tied === 0
			? totals.met
				? "No regular season games"
				: "Never met"
			: won === lost
				? `Tied ${record(won, lost, tied)}`
				: won > lost
					? `${a.abbrev} leads ${record(won, lost, tied)}`
					: `${b.abbrev} leads ${record(lost, won, tied)}`;
	return (
		<div
			className="ps-hero rv-hero"
			style={
				{
					"--ps-a-bg": ca.bg,
					"--ps-a-fg": ca.fg,
					"--ps-a-accent": ca.accent,
					"--ps-h-bg": cb.bg,
					"--ps-h-fg": cb.fg,
					"--ps-h-accent": cb.accent,
				} as CSSProperties
			}
		>
			<div className="ps-hero-tag">
				{since === undefined ? "All-time" : `All-time since ${since}`}
			</div>
			<HeroTeam
				college={college}
				t={a}
				side="away"
				wins={won}
				series={totals.series[0]}
			/>
			<div className="ps-mid">
				<div className="ps-status">{status}</div>
				<div className="ps-bestof">Regular season</div>
			</div>
			<HeroTeam
				college={college}
				t={b}
				side="home"
				wins={lost}
				series={totals.series[1]}
			/>
		</div>
	);
};

// (Two schools: each postseason game they played, its box score.)
const Meetings = ({
	college,
	meetings,
	teams,
}: Pick<Props, "college" | "meetings" | "teams">) => {
	const [a, b] = teams;
	return (
		<RailCard
			title={college ? "Postseason meetings" : "Playoff meetings"}
			className="lh-o2"
		>
			{meetings.length === 0 ? (
				<p className="rv-none">
					{college
						? "Never met in the postseason."
						: "Never met in the playoffs."}
				</p>
			) : (
				<ul className="lh-list">
					{meetings.map((m) => {
						const winner = m.winnerTid;
						const hi = winner === undefined ? undefined : m.imgURLs[winner];
						const [x, y] = m.pts ?? [m.won, m.lost];
						const score = winner === b.tid ? `${y}-${x}` : `${x}-${y}`;
						return (
							<li key={`${m.season}-${m.round}`}>
								<a
									className={clsx("rv-meeting", { "rv-finals": m.finals })}
									href={
										college
											? m.gid !== undefined
												? helpers.leagueUrl([
														"game_log",
														`${a.abbrev}_${a.tid}`,
														m.season,
														m.gid,
													])
												: helpers.leagueUrl(
														collegeTourneyUrlParts(m.season, m.page),
													)
											: helpers.leagueUrl([
													"playoff_series",
													m.season,
													`${m.abbrevs[a.tid]}_${a.tid}`,
													`${m.abbrevs[b.tid]}_${b.tid}`,
												])
									}
								>
									<span className="rv-meeting-season">{m.season}</span>
									<span className="rv-meeting-round">{m.label}</span>
									<span className="rv-meeting-result">
										{winner === undefined ? (
											`${m.abbrevs[a.tid]} ${m.won}, ${m.abbrevs[b.tid]} ${m.lost}`
										) : (
											<>
												<Logo url={hi} size={22} />
												<span>
													{m.abbrevs[winner]} won
													{college && !m.pts ? "" : ` ${score}`}
												</span>
											</>
										)}
									</span>
								</a>
							</li>
						);
					})}
				</ul>
			)}
		</RailCard>
	);
};

const Seasons = ({ seasons, teams }: Pick<Props, "seasons" | "teams">) => {
	const [a, b] = teams;
	if (seasons.length === 0) {
		return null;
	}
	return (
		<RailCard title="Season by season" className="lh-o4">
			<ul className="rv-seasons">
				{seasons.map((s) => {
					const games = s.won + s.lost + s.tied;
					const lead = s.won > s.lost ? a : s.lost > s.won ? b : undefined;
					const colors = lead ? bannerColors(lead.colors) : undefined;
					return (
						<li
							key={s.season}
							className={clsx("rv-season", { "rv-season-even": !lead })}
							style={
								colors
									? ({ "--rv-lead": colors.bg } as CSSProperties)
									: undefined
							}
						>
							<span className="rv-season-year">{s.season}</span>
							<span className="rv-season-record">
								{games === 0
									? "-"
									: lead
										? `${lead.abbrev} ${record(Math.max(s.won, s.lost), Math.min(s.won, s.lost), s.tied)}`
										: `Split ${record(s.won, s.lost, s.tied)}`}
							</span>
							{s.playoffs ? (
								<span className="rv-season-playoffs">
									{s.playoffs.label}
									{s.playoffs.winnerTid === a.tid
										? `: ${a.abbrev}`
										: s.playoffs.winnerTid === b.tid
											? `: ${b.abbrev}`
											: ""}
								</span>
							) : null}
						</li>
					);
				})}
			</ul>
		</RailCard>
	);
};

// (The page's, and a rivalry's quick look's - see LinkPreview.)
export const Totals = ({
	college,
	teams,
	seasons,
	meetings,
}: Pick<Props, "college" | "teams" | "seasons" | "meetings">) => {
	const [a, b] = teams;
	let won = 0;
	let lost = 0;
	let pts = 0;
	let oppPts = 0;
	let gp = 0;
	for (const s of seasons) {
		won += s.won;
		lost += s.lost;
		pts += s.pts;
		oppPts += s.oppPts;
		gp += s.won + s.lost + s.tied;
	}
	const count = (f: (m: (typeof meetings)[number]) => boolean) =>
		meetings.filter(f).length;
	const rows: [string, number | string, number | string, boolean][] = [
		["Regular season wins", won, lost, true],
		[
			"Points per game",
			gp ? (pts / gp).toFixed(1) : "-",
			gp ? (oppPts / gp).toFixed(1) : "-",
			gp > 0,
		],
		[
			college ? "Postseason games won" : "Playoff games won",
			meetings.reduce((sum, m) => sum + m.won, 0),
			meetings.reduce((sum, m) => sum + m.lost, 0),
			true,
		],
		// (A college meeting is one game.)
		...(college
			? []
			: [
					[
						"Playoff series won",
						count((m) => m.winnerTid === a.tid),
						count((m) => m.winnerTid === b.tid),
						true,
					] as [string, number, number, boolean],
				]),
		[
			college ? "Title games won" : "Finals won",
			count((m) => m.finals && m.winnerTid === a.tid),
			count((m) => m.finals && m.winnerTid === b.tid),
			true,
		],
	];
	return (
		<RailCard title="All-time" className="lh-o3">
			<table className="ps-compare">
				<thead>
					<tr>
						<th>
							<Logo url={a.imgURLSmall ?? a.imgURL} size={18} /> {a.abbrev}
						</th>
						<th className="ps-compare-label" />
						<th>
							{b.abbrev} <Logo url={b.imgURLSmall ?? b.imgURL} size={18} />
						</th>
					</tr>
				</thead>
				<tbody>
					{rows.map(([label, x, y, compare]) => (
						<tr key={label}>
							<td
								className={clsx({
									"fw-bold": compare && Number(x) > Number(y),
								})}
							>
								{x}
							</td>
							<td className="ps-compare-label">{label}</td>
							<td
								className={clsx({
									"fw-bold": compare && Number(y) > Number(x),
								})}
							>
								{y}
							</td>
						</tr>
					))}
				</tbody>
			</table>
		</RailCard>
	);
};

// A game's line, to its box score (or not, linked false).
const GameLink = ({
	children,
	href,
	linked,
}: {
	children: ReactNode;
	href: string;
	linked: boolean;
}) =>
	linked ? (
		<a className="rv-game" href={href}>
			{children}
		</a>
	) : (
		<span className="rv-game">{children}</span>
	);

export const Recent = ({
	college,
	linked = true,
	recent,
	teams,
}: Pick<Props, "college" | "recent" | "teams"> & {
	// (A quick look's: no links - see LinkPreview.)
	linked?: boolean;
}) => {
	if (recent.length === 0) {
		return null;
	}
	const byTid = new Map(teams.map((t) => [t.tid, t]));
	const [a] = teams;
	const wins = recent.filter((game) => {
		const i = game.teams[0].tid === a.tid ? 0 : 1;
		return getWinner(game.teams) === i;
	}).length;
	const losses = recent.filter((game) => {
		const winner = getWinner(game.teams);
		const i = game.teams[0].tid === a.tid ? 0 : 1;
		return winner !== -1 && winner !== i;
	}).length;
	const [b] = teams.slice(1);
	const lead =
		wins === losses
			? `Split ${wins}-${losses}`
			: wins > losses
				? `${a.abbrev} ${wins}-${losses}`
				: `${b!.abbrev} ${losses}-${wins}`;
	return (
		<RailCard title={`Last ${recent.length} games`} className="lh-o5">
			<div className="ps-record">{lead}</div>
			<ul className="lh-list">
				{recent.map((game) => {
					const [t0, t1] = game.teams;
					const home = byTid.get(t0.tid)!;
					const away = byTid.get(t1.tid)!;
					const winner = getWinner(game.teams);
					const ot = helpers.overtimeText(game.overtimes ?? 0, game.numPeriods);
					return (
						<li key={game.gid}>
							<GameLink
								href={helpers.leagueUrl([
									"game_log",
									teamPart(home),
									game.season,
									game.gid,
								])}
								linked={linked}
							>
								<span className="rv-game-when">
									{game.date
										? formatGameDate(game.date, "withYear")
										: `${game.season}, day ${game.day}`}
									{game.playoffs ? (
										<span className="rv-game-tag">
											{college ? "Postseason" : "Playoffs"}
										</span>
									) : null}
								</span>
								<span className="rv-game-score">
									<span className={clsx({ "fw-bold": winner === 1 })}>
										{away.abbrev} {t1.pts}
									</span>
									{" @ "}
									<span className={clsx({ "fw-bold": winner === 0 })}>
										{home.abbrev} {t0.pts}
									</span>
									{ot ? ` ${ot}` : ""}
								</span>
							</GameLink>
						</li>
					);
				})}
			</ul>
		</RailCard>
	);
};

const Rivalry = ({ college, meetings, recent, seasons, teams }: Props) => {
	const [a, b] = teams;
	useTitleBar({ title: `${a.abbrev} vs. ${b.abbrev}` });

	let won = 0;
	let lost = 0;
	let tied = 0;
	for (const s of seasons) {
		won += s.won;
		lost += s.lost;
		tied += s.tied;
	}
	const since =
		seasons.length > 0 ? Math.min(...seasons.map((s) => s.season)) : undefined;

	return (
		<>
			<Hero
				college={college}
				teams={teams}
				totals={{
					won,
					lost,
					tied,
					met: meetings.length > 0,
					// (Schools: postseason games won.)
					series: college
						? [
								meetings.reduce((sum, m) => sum + m.won, 0),
								meetings.reduce((sum, m) => sum + m.lost, 0),
							]
						: [
								meetings.filter((m) => m.winnerTid === a.tid).length,
								meetings.filter((m) => m.winnerTid === b.tid).length,
							],
				}}
				since={since}
			/>
			<div className="lh-grid">
				<div className="lh-main">
					<Meetings college={college} meetings={meetings} teams={teams} />
					<Seasons seasons={seasons} teams={teams} />
				</div>
				<div className="lh-rail">
					<Totals
						college={college}
						teams={teams}
						seasons={seasons}
						meetings={meetings}
					/>
					<Recent college={college} recent={recent} teams={teams} />
				</div>
			</div>
		</>
	);
};

export default Rivalry;
