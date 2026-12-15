import clsx from "clsx";
import type { CSSProperties, ReactNode } from "react";
import getWinner from "../../../common/getWinner.ts";
import { processPlayerStats } from "../../../common/processPlayerStats.ts";
import { getBestPlayerBoxScore } from "../../../common/getBestPlayerBoxScore.ts";
import type { NationalTag as NationalTagType } from "../../../common/types.ts";
import { helpers } from "../../util/helpers.ts";
import { useLocal } from "../../util/local.ts";
import { usePlayerFace } from "../../util/playerFaces.ts";
import { NationalTag } from "../NationalTag.tsx";
import { PlayerPicture } from "../PlayerPicture.tsx";
import { bannerColors, useAllTeamColors } from "../TeamBanner.tsx";
import { seriesLine } from "./seriesLine.ts";
import { spreadLine } from "./spreadLine.ts";
import { useHubContext, useHubTeam } from "./hubTeams.ts";
import { collegeTourneyUrlParts } from "../../../common/collegePlayoffSeries.ts";
import { useLogoOnColor } from "../../util/logoOnColor.ts";

// A NIGHT'S GAME IN THE HUB, as NBA.com's scoreboard shows one: a card with
// each team's colors at its end, its city, name and score, "Final" (under
// its network, if it was on one) and the series between them (linked to
// its page), the card linked to the box score, with the game's recap line under it; beside both, each team's
// two best lines of the night (on a phone, each team's top game score under
// the card instead).

type Branding = { region: string; name: string; abbrev: string };

export type GameCardTeam = {
	tid: number;
	pts: number;
	won?: number;
	lost?: number;
	tied?: number;
	otl?: number;
	players?: any[];
	playoffs?: { seed: number; won: number; lost: number };
	// A school's place in the Top 25 (the college Daily Schedule).
	rank?: number;
	// Its seed in a college tournament game, in the rank's place.
	seed?: number;
	// And its conference record.
	wonConf?: number;
	lostConf?: number;
	branding?: Branding & {
		imgURL?: string;
		imgURLSmall?: string;
		// (That season's colors, for a club that has since rebranded.)
		colors?: string[];
	};
};

export type GameCardGame = {
	gid: number;
	season?: number;
	overtimes?: number;
	numPeriods?: number;
	playoffs?: boolean;
	numGamesToWinSeries?: number;
	// The pregame line, home's side (Game.spread).
	spread?: number;
	// The national network it was on, if any (see nationalTagsPlayed).
	national?: NationalTagType;
	// A college tournament game's tournament, region and round, and its
	// tournament's page (collegeLevel/tourneyGames.ts).
	tourney?: string;
	tourneyPage?: string;
	teams: [GameCardTeam, GameCardTeam];
};

export const useBrand = (t: {
	tid: number;
	branding?: GameCardTeam["branding"];
}) => {
	const info = useHubTeam()(t.tid);
	return {
		region: t.branding?.region ?? info?.region ?? "",
		name: t.branding?.name ?? info?.name ?? "",
		abbrev: t.branding?.abbrev ?? info?.abbrev ?? "",
		logo:
			t.branding?.imgURL ??
			t.branding?.imgURLSmall ??
			info?.imgURL ??
			info?.imgURLSmall,
		smallLogo:
			t.branding?.imgURLSmall ??
			t.branding?.imgURL ??
			info?.imgURLSmall ??
			info?.imgURL,
	};
};

export const Logo = ({
	url,
	size,
	on,
}: {
	url: string | undefined;
	size: number;
	// The team color it sits on (see logoOnColor.ts).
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

// A school's Top 25 rank, before its name - in a tournament game, its seed.
export const RankTag = ({ rank, seed }: { rank?: number; seed?: number }) =>
	seed !== undefined ? (
		<span className="lh-gc-rank" title="Seed">
			{seed}
		</span>
	) : rank !== undefined ? (
		<span className="lh-gc-rank">{rank}</span>
	) : null;

// A college tournament's page, for a tournament game's tag: its own
// bracket (a conference's, the Invitational's, an event's), else the
// national tournament's.
export const tourneyUrl = (season: number, page: string | undefined) =>
	helpers.leagueUrl(collegeTourneyUrlParts(season, page));

// "Game 5", "SAS leads 3-2": the series after the game.
const seriesAfter = (game: GameCardGame, abbrevs: [string, string]) => {
	const [home, away] = game.teams;
	if (!game.playoffs || !home.playoffs || !away.playoffs) {
		return undefined;
	}
	return seriesLine({
		won: [home.playoffs.won, away.playoffs.won],
		abbrevs,
		toWin: game.numGamesToWinSeries,
	});
};

// A box score line's columns: points, rebounds, assists, then what stood
// out (steals, blocks, threes), then the shooting.
const statColumns = (p: any): [string, string][] => {
	const s = processPlayerStats(p, ["pts", "trb", "ast", "stl", "blk", "tp"]);
	const cols: [string, string][] = [
		[String(s.pts ?? 0), "PTS"],
		[String(s.trb ?? 0), "REB"],
		[String(s.ast ?? 0), "AST"],
	];
	const extras = (
		[
			[s.stl ?? 0, "STL", 2],
			[s.blk ?? 0, "BLK", 2],
			[s.tp ?? 0, "3PM", 3],
		] as [number, string, number][]
	)
		.filter(([value, , min]) => value >= min)
		.sort((a, b) => b[0] - b[2] - (a[0] - a[2]));
	for (const [value, label] of extras.slice(0, 2)) {
		cols.push([String(value), label]);
	}
	if (cols.length < 5 && p.fga !== undefined) {
		cols.push([`${p.fg ?? 0}/${p.fga}`, "FG"]);
	}
	if (cols.length < 5 && p.fta !== undefined) {
		cols.push([`${p.ft ?? 0}/${p.fta}`, "FT"]);
	}
	return cols.slice(0, 5);
};

export const Face = ({ pid, season }: { pid: number; season: number }) => {
	const { lid } = useLocal(["lid"]);
	const face = usePlayerFace(pid, season, lid);
	return (
		<div className="lh-gc-face">
			{face && (face.face || face.imgURL) ? (
				<PlayerPicture
					face={face.face}
					imgURL={face.imgURL}
					colors={face.colors}
					jersey={face.jersey}
					tid={face.tid}
					lazy
				/>
			) : null}
		</div>
	);
};

// ON A PHONE, under a game's card (no room for the lines beside it): a
// player from each team on his own side, mirrored like the card - his face,
// his name, and a line of numbers.
export type PhonePlayer = { p: any; cols: [string, string][] };

const PhonePlayerLine = ({
	player: { p, cols },
	season,
}: {
	player: PhonePlayer;
	season: number;
}) => {
	const name: string = p.name ?? "";
	const space = name.indexOf(" ");
	const short = space > 0 ? `${name[0]}. ${name.slice(space + 1)}` : name;
	return (
		<a className="lh-gc-prev" href={helpers.leagueUrl(["player", p.pid])}>
			<Face pid={p.pid} season={season} />
			<span className="lh-gc-prev-text">
				<span className="lh-gc-prev-name">{short}</span>
				<span className="lh-gc-prev-stats">
					{cols.map(([value, label]) => (
						<span key={label}>
							<b>{value}</b>
							{label}
						</span>
					))}
				</span>
			</span>
		</a>
	);
};

export const PhonePlayers = ({
	away,
	home,
	season,
}: {
	away?: PhonePlayer;
	home?: PhonePlayer;
	season: number;
}) => {
	if (!away && !home) {
		return null;
	}
	return (
		<div className="lh-gc-previews">
			<div className="lh-gc-prev-side">
				{away ? <PhonePlayerLine player={away} season={season} /> : null}
			</div>
			<div className="lh-gc-prev-side lh-gc-prev-home">
				{home ? <PhonePlayerLine player={home} season={season} /> : null}
			</div>
		</div>
	);
};

// A team's top game score of the night, with his points, rebounds and
// assists (a phone's line under the card).
const topGameScore = (players: any[] | undefined): PhonePlayer | undefined => {
	let best: any;
	let bestScore = -Infinity;
	for (const p of players ?? []) {
		if (!p.min) {
			continue;
		}
		const score = helpers.gameScore(p);
		if (score > bestScore) {
			best = p;
			bestScore = score;
		}
	}
	if (!best) {
		return undefined;
	}
	const s = processPlayerStats(best, ["pts", "trb", "ast"]);
	return {
		p: best,
		cols: [
			[String(s.pts ?? 0), "PTS"],
			[String(s.trb ?? 0), "REB"],
			[String(s.ast ?? 0), "AST"],
		],
	};
};

// A team's two best lines of the night, best first.
const bestTwo = (players: any[] | undefined): any[] => {
	if (!players) {
		return [];
	}
	const first = getBestPlayerBoxScore(players);
	if (!first) {
		return [];
	}
	const rest = players.filter((p) => p !== first.p);
	const second = getBestPlayerBoxScore(rest);
	return second ? [first.p, second.p] : [first.p];
};

const Leader = ({ p, season }: { p: any; season: number }) => {
	const name: string = p.name ?? "";
	const space = name.indexOf(" ");
	const first = space > 0 ? name.slice(0, space) : "";
	const last = space > 0 ? name.slice(space + 1) : name;
	return (
		<div className="lh-gc-leader">
			{/* (The face and the name one link to the player.) */}
			<a className="lh-gc-player" href={helpers.leagueUrl(["player", p.pid])}>
				<Face pid={p.pid} season={season} />
				<span className="lh-gc-leader-name">
					<span className="lh-gc-first">{first}</span>
					<span className="lh-gc-last">{last}</span>
				</span>
			</a>
			<div className="lh-gc-stats">
				{statColumns(p).map(([value, label]) => (
					<div
						key={label}
						className={clsx("lh-gc-stat", { frac: value.includes("/") })}
					>
						<b>{value}</b>
						<span>{label}</span>
					</div>
				))}
			</div>
		</div>
	);
};

const TeamLeaders = ({ t, season }: { t: GameCardTeam; season: number }) => {
	const brand = useBrand(t);
	const players = bestTwo(t.players);
	if (players.length === 0) {
		return null;
	}
	return (
		<div className="lh-gc-team-leaders">
			<span className="lh-gc-leader-logo">
				<Logo url={brand.smallLogo} size={18} />
			</span>
			<div className="lh-gc-team-players">
				{players.map((p) => (
					<Leader key={p.pid} p={p} season={season} />
				))}
			</div>
		</div>
	);
};

export const Side = ({
	t,
	side,
	colors,
	logo,
	href,
	label,
}: {
	t: { tid: number };
	side: "away" | "home";
	colors: string[] | undefined;
	logo: string | undefined;
	// (Where the card itself isn't a link: the logo to the team's page.)
	href?: string;
	label?: string;
}) => {
	const { accent, bg } = bannerColors(colors);
	const props = {
		className: clsx(
			"lh-gc-side",
			// (Whole class names: the build keeps only styles whose names it
			// finds written out in the code.)
			side === "home" ? "lh-gc-side-home" : "lh-gc-side-away",
		),
		style: { "--gc-accent": accent } as CSSProperties,
		"data-tid": t.tid,
	};
	return href ? (
		<a {...props} href={href} aria-label={label} title={label}>
			<Logo url={logo} size={44} on={bg} />
		</a>
	) : (
		<div {...props}>
			<Logo url={logo} size={44} on={bg} />
		</div>
	);
};

const TeamWords = ({
	t,
	side,
	lost,
}: {
	t: GameCardTeam;
	side: "away" | "home";
	lost: boolean;
}) => {
	const brand = useBrand(t);
	// Its record (in the playoffs, its seed).
	const record = t.playoffs
		? `No. ${t.playoffs.seed}`
		: t.won !== undefined && t.lost !== undefined
			? helpers.formatTeamRecord({ ...t, won: t.won, lost: t.lost })
			: undefined;
	return (
		<div
			className={clsx(
				"lh-gc-team",
				side === "home" ? "lh-gc-team-home" : "lh-gc-team-away",
				{ lost },
			)}
		>
			<div className="lh-gc-region">
				<RankTag rank={t.rank} seed={t.seed} />
				{brand.region}
			</div>
			<div
				className={clsx("lh-gc-name", {
					"lh-gc-name-long": brand.name.length >= 8,
					"lh-gc-name-xlong": brand.name.length >= 11,
				})}
			>
				{brand.name}
			</div>
			<div className="lh-gc-scoreline">
				<div className="lh-gc-score">{t.pts}</div>
				{record ? <div className="lh-gc-record">{record}</div> : null}
			</div>
		</div>
	);
};

// A series' own page, by its two teams.
export const seriesUrl = (
	season: number,
	a: { tid: number; abbrev: string },
	b: { tid: number; abbrev: string },
) =>
	helpers.leagueUrl([
		"playoff_series",
		season,
		`${a.abbrev}_${a.tid}`,
		`${b.abbrev}_${b.tid}`,
	]);

// The series, on a tag hung from the top of the card over the seam: a link
// to its page, where there is one.
export const SeriesTag = ({
	text,
	href,
	title = "Series",
}: {
	text: string;
	href?: string;
	title?: string;
}) =>
	href ? (
		<a className="lh-gc-series" href={href} title={title}>
			{text}
		</a>
	) : (
		<div className="lh-gc-series">{text}</div>
	);

export const GameCard = ({
	game,
	children,
	seriesLink = true,
}: {
	game: GameCardGame;
	// The recap line, under the card.
	children?: ReactNode;
	// (Not on the series' own page.)
	seriesLink?: boolean;
}) => {
	const { season: currentSeason } = useLocal(["season"]);
	const season = game.season ?? currentSeason;
	const colors = useAllTeamColors();
	const [home, away] = game.teams;
	const homeBrand = useBrand(home);
	const awayBrand = useBrand(away);
	const winner = getWinner(game.teams);
	const ot = helpers.overtimeText(game.overtimes, game.numPeriods);
	const series: [string, string | undefined] | undefined = game.tourney
		? [game.tourney, undefined]
		: seriesAfter(game, [homeBrand.abbrev, awayBrand.abbrev]);
	const line = spreadLine(game.spread, homeBrand.abbrev, awayBrand.abbrev);
	const boxScore = helpers.leagueUrl([
		"game_log",
		`${homeBrand.abbrev}_${home.tid}`,
		season,
		game.gid,
	]);

	// Each half in its team's colors (that season's), the two meeting on a
	// slant.
	const hub = useHubContext();
	const awayColors =
		away.branding?.colors ?? hub?.teams[away.tid]?.colors ?? colors?.[away.tid];
	const homeColors =
		home.branding?.colors ?? hub?.teams[home.tid]?.colors ?? colors?.[home.tid];
	const a = bannerColors(awayColors);
	const h = bannerColors(homeColors);
	const halves = {
		"--gc-a-bg": a.bg,
		"--gc-a-fg": a.fg,
		"--gc-h-bg": h.bg,
		"--gc-h-fg": h.fg,
	} as CSSProperties;

	return (
		<div className="lh-gc">
			<div className="lh-gc-row">
				<div className="lh-gc-main">
					<div
						className={clsx(
							"lh-gc-card",
							"lh-gc-played",
							series && "lh-gc-has-series",
							game.tourney && "lh-gc-has-tourney",
						)}
						style={halves}
					>
						{/* The whole card the box score's link (a cover, so the
						series' tag can be a link of its own). */}
						<a
							className="lh-gc-cover"
							href={boxScore}
							title="Box score"
							aria-label={`${awayBrand.region} ${awayBrand.name} ${away.pts}, ${homeBrand.region} ${homeBrand.name} ${home.pts}, box score`}
						/>
						<Side
							t={away}
							side="away"
							colors={awayColors}
							logo={awayBrand.logo}
						/>
						<TeamWords t={away} side="away" lost={winner === 0} />
						{/* The series, on a tag hung from the top over the seam. */}
						{series ? (
							<SeriesTag
								text={series[1] ? `${series[0]} · ${series[1]}` : series[0]}
								href={
									game.tourney
										? tourneyUrl(season, game.tourneyPage)
										: seriesLink
											? seriesUrl(
													season,
													{ tid: home.tid, abbrev: homeBrand.abbrev },
													{ tid: away.tid, abbrev: awayBrand.abbrev },
												)
											: undefined
								}
								title={game.tourney ? "Bracket" : undefined}
							/>
						) : null}
						<div className="lh-gc-mid">
							{game.national ? (
								<div className="lh-gc-net">
									<NationalTag tag={game.national} />
								</div>
							) : null}
							<div className="lh-gc-final">Final{ot ? `/${ot}` : ""}</div>
							{line ? (
								<div className="lh-gc-line" title="Pregame spread">
									{line}
								</div>
							) : null}
						</div>
						<TeamWords t={home} side="home" lost={winner === 1} />
						<Side
							t={home}
							side="home"
							colors={homeColors}
							logo={homeBrand.logo}
						/>
					</div>
					<PhonePlayers
						away={topGameScore(away.players)}
						home={topGameScore(home.players)}
						season={season}
					/>
					{children}
				</div>
				<div className="lh-gc-leaders">
					<TeamLeaders t={away} season={season} />
					<TeamLeaders t={home} season={season} />
				</div>
			</div>
		</div>
	);
};

// A PLAYED GAME IN A LINE A TEAM, for a night that's over (its front page):
// "Final" and the line over it, then each team - logo, name, record, its
// top game score's numbers, its score - the whole of it the box score's
// link. The night's scores at a glance, in a fraction of a card's room.
const leaderText = (players: any[] | undefined) => {
	const top = topGameScore(players);
	if (!top) {
		return "";
	}
	const name: string = top.p.name ?? "";
	const space = name.indexOf(" ");
	const last = space > 0 ? name.slice(space + 1) : name;
	return `${last} ${top.cols
		.filter(([value, label]) => label === "PTS" || Number(value) >= 5)
		.map(([value, label]) => `${value} ${label}`)
		.join(" ")}`;
};

const ScoreLineTeam = ({ t, lost }: { t: GameCardTeam; lost: boolean }) => {
	const brand = useBrand(t);
	const record = t.playoffs
		? `No. ${t.playoffs.seed}`
		: t.won !== undefined && t.lost !== undefined
			? helpers.formatTeamRecord({ ...t, won: t.won, lost: t.lost })
			: undefined;
	return (
		<div className={clsx("lh-sl-team", { lost })}>
			<Logo url={brand.smallLogo} size={18} />
			<span className="lh-sl-name">
				<RankTag rank={t.rank} seed={t.seed} />
				{brand.name || brand.abbrev}
			</span>
			{record ? <span className="lh-sl-rec">{record}</span> : null}
			<span className="lh-sl-lead">{leaderText(t.players)}</span>
			<b className="lh-sl-pts">{t.pts}</b>
		</div>
	);
};

export const ScoreLine = ({ game }: { game: GameCardGame }) => {
	const { season: currentSeason } = useLocal(["season"]);
	const season = game.season ?? currentSeason;
	const [home, away] = game.teams;
	const homeBrand = useBrand(home);
	const awayBrand = useBrand(away);
	const winner = getWinner(game.teams);
	const ot = helpers.overtimeText(game.overtimes, game.numPeriods);
	const series = game.tourney
		? game.tourney
		: seriesAfter(game, [homeBrand.abbrev, awayBrand.abbrev])
				?.filter(Boolean)
				.join(" · ");
	const line = spreadLine(game.spread, homeBrand.abbrev, awayBrand.abbrev);
	return (
		<a
			className="lh-sl"
			href={helpers.leagueUrl([
				"game_log",
				`${homeBrand.abbrev}_${home.tid}`,
				season,
				game.gid,
			])}
		>
			<div className="lh-sl-head">
				<span className="lh-sl-final">Final{ot ? `/${ot}` : ""}</span>
				{series ? <span>{series}</span> : null}
				{line ? <span title="Pregame spread">{line}</span> : null}
				{game.national ? (
					<span className="lh-sl-net">
						<NationalTag tag={game.national} />
					</span>
				) : null}
			</div>
			<ScoreLineTeam t={away} lost={winner === 0} />
			<ScoreLineTeam t={home} lost={winner === 1} />
		</a>
	);
};
