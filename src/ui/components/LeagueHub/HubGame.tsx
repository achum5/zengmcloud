import clsx from "clsx";
import { useMemo, type CSSProperties, type ReactNode } from "react";
import { schoolConfRecord } from "../../../common/collegeTypes.ts";
import getWinner from "../../../common/getWinner.ts";
import { statusLines } from "../../../common/liveGameStatus.ts";
import { showTeamOvr } from "../../../common/teamRatings.ts";
import { formatTip } from "../../../common/tipTimes.ts";
import type { HubPreview } from "../../../worker/util/gamePreviews.ts";
import type { HubStory } from "../../../worker/views/dailyScheduleHub.ts";
import {
	useLiveFacts,
	useLiveGame,
	useLiveGoingIn,
	useLivePts,
} from "../../hooks/useLiveGames.ts";
import { helpers } from "../../util/helpers.ts";
import { useLocal } from "../../util/local.ts";
import { NationalTag } from "../NationalTag.tsx";
import { BetLink } from "../Sportsbook/BetLink.tsx";
import { bannerColors } from "../TeamBanner.tsx";
import {
	bigNumbers,
	boxUrl,
	lastName,
	Picture,
	teamVars,
	useColorsOf,
} from "./FrontPage.tsx";
import {
	allStarTeamsUrl,
	isAllStarCard,
	Logo,
	RankTag,
	seriesUrl,
	StoryIcon,
	topGameScore,
	tourneyUrl,
	useBrand,
	type GameCardGame,
} from "./GameCard.tsx";
import {
	bothLeaders,
	ByPeriod,
	GoingOn,
	leaderCols,
	LiveLine,
} from "./LiveCard.tsx";
import { seriesLine } from "./seriesLine.ts";
import { spreadLine } from "./spreadLine.ts";
import { parseStory, shortStory } from "./storyParts.ts";
import {
	PlayIcon,
	recordOf,
	SimIcon,
	toWatchLine,
	type UpcomingCardActions,
	type UpcomingCardGame,
	type UpcomingCardTeam,
} from "./UpcomingCard.tsx";

// ONE OF THE NIGHT'S GAMES, ALL OF IT ON ONE CARD, TEAM AGAINST TEAM: at each
// end a team's logo on its colors, by it its name with its record (or its
// points), and between them when it tips, how it stands or that it's over,
// and its line. Under that, small, a man of each side's with his numbers,
// then its headline, and to watch it or sim it.
// Every game's is the same size (Alex).

type Team = UpcomingCardTeam & { pts?: number };
type AnyGame = Pick<
	UpcomingCardGame,
	| "gid"
	| "national"
	| "numGamesToWinSeries"
	| "planned"
	| "spread"
	| "total"
	| "tourney"
	| "tourneyPage"
	| "winProb"
> & { teams: [Team, Team] };

// Its place in its series or its tournament, and the page that's on.
const useSeries = (
	game: AnyGame,
	season: number,
	played: boolean,
): { number?: string; text?: string; href?: string } | undefined => {
	const [home, away] = game.teams;
	const h = { tid: home.tid, abbrev: useBrand(home).abbrev };
	const a = { tid: away.tid, abbrev: useBrand(away).abbrev };
	if (isAllStarCard(game)) {
		return { number: "All-Star Game" };
	}
	if (game.tourney) {
		return { text: game.tourney, href: tourneyUrl(season, game.tourneyPage) };
	}
	const href = seriesUrl(season, h, a);
	if (game.planned) {
		return game.planned.number === undefined
			? undefined
			: {
					number: `Game ${game.planned.number}`,
					text: game.planned.ifNecessary ? "If necessary" : undefined,
					href,
				};
	}
	if (home.playoffs?.won === undefined || away.playoffs?.won === undefined) {
		return undefined;
	}
	const line = seriesLine({
		won: [home.playoffs.won, away.playoffs.won],
		abbrevs: [h.abbrev, a.abbrev],
		toWin: game.numGamesToWinSeries,
		upcoming: !played,
	});
	return line ? { number: line[0], text: line[1], href } : undefined;
};

// Its line, under when it tips or its Final.
const Line = ({ game, played }: { game: AnyGame; played: boolean }) => {
	const [home, away] = game.teams;
	const line = spreadLine(
		game.spread,
		useBrand(home).abbrev,
		useBrand(away).abbrev,
	);
	const bet = !played && !game.planned && !isAllStarCard(game);
	if (!line && game.total === undefined && !bet) {
		return null;
	}
	const words = (
		<>
			{line ? (
				<span title={played ? "Pregame spread" : "Spread"}>
					{line}
					{game.winProb !== undefined && line !== "PK"
						? ` (${game.winProb}%)`
						: null}
				</span>
			) : null}
			{game.total !== undefined ? (
				<span title="Over/under">O/U {game.total}</span>
			) : null}
		</>
	);
	return bet ? (
		<BetLink className="hub-game-line" gid={game.gid}>
			{words}
		</BetLink>
	) : (
		<span className="hub-game-line">{words}</span>
	);
};

// The card's last row, if it needs one: how its series stands, and to watch it
// or sim it (down here, clear of everything else there is to tap).
const Foot = ({
	actions,
	children,
	series,
}: {
	actions?: UpcomingCardActions;
	children?: ReactNode;
	series: ReturnType<typeof useSeries>;
}) =>
	series?.text || actions || children ? (
		<div className="hub-foot">
			<span>
				{series?.text ? <a href={series.href}>{series.text}</a> : null}
			</span>
			{actions ? (
				<span
					className={clsx("hub-foot-acts", { "hub-foot-own": actions.own })}
					title={actions.title}
				>
					<button
						type="button"
						disabled={actions.disabled}
						onClick={actions.onWatch}
					>
						<PlayIcon />
						Watch
					</button>
					<button
						type="button"
						disabled={actions.disabled}
						onClick={actions.onSim}
					>
						<SimIcon />
						Sim
					</button>
				</span>
			) : null}
			{children}
		</div>
	) : null;

// --- The card ----------------------------------------------------------------

type CardMan = { pid: number; name: string; cols: [string, string][] };

// How wide a word is in this page's bold type, in ems, near enough.
const emsOf = (text: string) => {
	let ems = 0;
	for (const letter of text) {
		ems += /[MWmw]/.test(letter)
			? 0.92
			: /[ '.Iijl|]/.test(letter)
				? 0.32
				: /[frt-]/.test(letter)
					? 0.43
					: /[\d&A-Z]/.test(letter)
						? 0.72
						: 0.62;
	}
	return Math.max(ems, 0.5);
};

// As big as the side has room for: whole on one line, or on two where that
// would be too small to read (see .hub-match-name).
const fitVars = (text: string) =>
	({
		"--line": emsOf(text),
		"--word": Math.max(...text.split(" ").map(emsOf)),
	}) as CSSProperties;

// A team at its end of the card: its logo on its colors, then its name with
// its points, or with its record going in.
const TeamEnd = ({
	allStars,
	colors: ownColors,
	home,
	lost,
	season,
	t,
}: {
	allStars: boolean;
	// (Where the league doesn't know its colors.)
	colors?: string[];
	home: boolean;
	lost?: boolean;
	season: number;
	t: Team;
}) => {
	const { challengeNoRatings, hideTeamRatings } = useLocal([
		"challengeNoRatings",
		"hideTeamRatings",
	]);
	const brand = useBrand(t);
	const colorsOf = useColorsOf();
	const colors = t.branding?.colors ?? colorsOf(t.tid) ?? ownColors;
	const conf = t.playoffs ? undefined : schoolConfRecord(t);
	const played = t.pts !== undefined;
	return (
		<a
			className={clsx("hub-match-team", {
				"hub-match-home": home,
				"hub-match-lost": lost,
			})}
			style={teamVars(colors)}
			href={
				allStars
					? allStarTeamsUrl(season)
					: helpers.leagueUrl(["roster", `${brand.abbrev}_${t.tid}`, season])
			}
		>
			<span className="hub-match-end">
				<Logo url={brand.logo} size={44} on={bannerColors(colors).bg} />
			</span>
			<span className="hub-match-words">
				<span
					className="hub-match-region"
					style={fitVars(
						`${t.seed ?? t.rank ?? ""} ${brand.region.toUpperCase()}`,
					)}
				>
					<RankTag rank={t.rank} seed={t.seed} />
					{brand.region}
				</span>
				<span className="hub-match-name" style={fitVars(brand.name)}>
					{brand.name}
				</span>
				{played ? <span className="hub-match-pts">{t.pts}</span> : null}
				<span className="hub-match-record">
					<b>{recordOf(t)}</b>
					{!played && conf !== undefined ? <span>{conf}</span> : null}
					{!played &&
					t.ovr !== undefined &&
					showTeamOvr({ challengeNoRatings, hideTeamRatings }) ? (
						<span>{t.ovr} ovr</span>
					) : null}
				</span>
			</span>
		</a>
	);
};

// Under the teams, small: a man of each side's, at its end.
const Men = ({
	men: [homeMan, awayMan],
	season,
	teams: [home, away],
}: {
	men: [CardMan | undefined, CardMan | undefined];
	season: number;
	teams: [Team, Team];
}) =>
	homeMan || awayMan ? (
		<div className="hub-match-men">
			{(
				[
					[awayMan, away],
					[homeMan, home],
				] as const
			).map(([man, t], i) => (
				<div key={i}>
					{man ? (
						<a href={helpers.leagueUrl(["player", man.pid])} title={man.name}>
							<span className="hub-pic-man">
								<Picture lazy pid={man.pid} season={season} tid={t.tid} />
							</span>
							<span className="hub-match-man">
								<b>{lastName(man.name)}</b>
								<span>
									{man.cols.map(([value, label]) => (
										<span key={label}>
											{value}
											<small>{label}</small>
										</span>
									))}
								</span>
							</span>
						</a>
					) : null}
				</div>
			))}
		</div>
	) : null;

const Card = ({
	children,
	cover,
	foot,
	men,
	mid,
	teams: [awayEnd, homeEnd],
}: {
	// What's told of it.
	children: ReactNode;
	// Under all of the card but what has a place of its own to go to (its
	// teams, its men, its series, its story).
	cover?: ReactNode;
	foot: ReactNode;
	men: ReactNode;
	// Between the teams: when it is, how it stands or that it's over, its line,
	// its story.
	mid: ReactNode;
	teams: [ReactNode, ReactNode];
}) => (
	<article className={clsx("hub-game", { "hub-game-linked": cover })}>
		{cover}
		<div className="hub-match">
			{awayEnd}
			<div className="hub-match-mid">{mid}</div>
			{homeEnd}
		</div>
		{men}
		{children || foot ? (
			<div className="hub-game-body">
				{children}
				{foot}
			</div>
		) : null}
	</article>
);

const Told = ({ head, more }: { head?: string; more?: ReactNode }) =>
	head || more ? (
		<div>
			{head ? <h3 className="hub-game-head">{head}</h3> : null}
			{more ? <div className="hub-game-more">{more}</div> : null}
		</div>
	) : null;

const teamEnds = (
	{ teams }: { teams: [Team, Team] },
	season: number,
	colors?: [string[] | undefined, string[] | undefined],
): [ReactNode, ReactNode] => {
	const [home, away] = teams;
	const winner =
		home.pts !== undefined && away.pts !== undefined
			? getWinner([{ pts: home.pts }, { pts: away.pts }])
			: undefined;
	const allStars = isAllStarCard({ teams });
	const end = (i: 0 | 1) => (
		<TeamEnd
			key={i}
			allStars={allStars}
			colors={colors?.[i]}
			home={i === 0}
			lost={winner !== undefined && winner === 1 - i}
			season={season}
			t={teams[i]}
		/>
	);
	return [end(1), end(0)];
};

// A side's man: the one its headline is about, else the side's best.
const pickMan = (
	tid: number,
	said: (HubPreview["man"] | undefined)[],
	best: any,
): CardMan | undefined => {
	const p = said.find((p) => p?.tid === tid);
	if (p) {
		return {
			pid: p.pid,
			name: p.name,
			cols: [
				[p.pts.toFixed(1), "PTS"],
				[p.reb.toFixed(1), "REB"],
				[p.ast.toFixed(1), "AST"],
			],
		};
	}
	const line = toWatchLine(best);
	return line
		? { pid: line.p.pid, name: line.p.name, cols: line.cols }
		: undefined;
};

export const HubUpcomingGame = ({
	actions,
	game,
	players,
	preview,
	when,
}: {
	actions?: UpcomingCardActions;
	game: UpcomingCardGame;
	// Each team's best player, home first.
	players?: [any, any];
	preview: HubPreview | undefined;
	// The day it's on, where there's no time.
	when: string;
}) => {
	const { season: currentSeason } = useLocal(["season"]);
	const season = game.season ?? currentSeason;
	const [home, away] = game.teams;
	const series = useSeries(game, season, false);
	const said = [preview?.man, preview?.other];
	return (
		<Card
			foot={<Foot actions={actions} series={series} />}
			men={
				<Men
					men={[
						pickMan(home.tid, said, players?.[0]),
						pickMan(away.tid, said, players?.[1]),
					]}
					season={season}
					teams={game.teams}
				/>
			}
			mid={
				<>
					{series?.number ? <small>{series.number}</small> : null}
					<span className="hub-match-when">
						{game.tip === undefined ? when : `${formatTip(game.tip)} ET`}
					</span>
					{game.national ? <NationalTag tag={game.national} /> : null}
					<Line game={game} played={false} />
				</>
			}
			teams={teamEnds(game, season)}
		>
			{preview ? <Told head={preview.headline} more={preview.text} /> : null}
		</Card>
	);
};

// (Its clock moves every second and the rest doesn't: each part of it listens
// for its own, as LiveCard's do.)
const LiveNowTag = ({ gid }: { gid: number }) => {
	const game = useLiveGame(gid);
	return (
		<span className="hub-match-tag hub-match-tag-live">
			{(game ? statusLines(game) : ["Live"]).join(" ")}
		</span>
	);
};

export const HubLiveGame = ({
	action,
	game,
	own,
	players,
}: {
	// Watch it (watchLiveAction).
	action: { title?: string; onClick: () => void };
	game: UpcomingCardGame;
	// The user's own team's game.
	own: boolean;
	// Each team's best player going in, home first.
	players?: [any, any];
}) => {
	const { season: currentSeason } = useLocal(["season"]);
	const season = game.season ?? currentSeason;
	const { gid } = game;
	const [home, away] = game.teams;
	const abbrevs: [string, string] = [
		useBrand(home).abbrev,
		useBrand(away).abbrev,
	];
	const goingIn = useLiveGoingIn(gid);
	const pts = useLivePts(gid);
	const leaders = useLiveFacts(gid, bothLeaders);
	const series = useSeries(game, season, false);
	const national = game.national ?? goingIn?.national;
	const teams: [Team, Team] = [
		{ ...home, pts: pts?.[0] },
		{ ...away, pts: pts?.[1] },
	];
	const manOf = (i: 0 | 1): CardMan | undefined => {
		const man = leaders?.[i][0];
		return man
			? { pid: man.pid, name: man.name, cols: leaderCols(man).slice(0, 3) }
			: pickMan(game.teams[i].tid, [], players?.[i]);
	};
	return (
		<Card
			cover={
				// (Held or hovered, its box score so far: util/linkPreview.ts.)
				<button
					type="button"
					className="hub-game-cover"
					data-preview-game={gid}
					title={action.title}
					aria-hidden
					tabIndex={-1}
					onClick={action.onClick}
				/>
			}
			foot={
				<Foot series={series}>
					<span className={clsx("hub-foot-acts", { "hub-foot-own": own })}>
						<button
							type="button"
							data-preview-game={gid}
							title={action.title}
							onClick={action.onClick}
						>
							<PlayIcon />
							Watch live
						</button>
					</span>
				</Foot>
			}
			men={
				<Men men={[manOf(0), manOf(1)]} season={season} teams={game.teams} />
			}
			mid={
				<>
					{series?.number ? <small>{series.number}</small> : null}
					<LiveNowTag gid={gid} />
					{national ? <NationalTag tag={national} /> : null}
					<LiveLine
						gid={gid}
						bet={!isAllStarCard(game)}
						pregame={game.spread}
						abbrevs={abbrevs}
					/>
				</>
			}
			teams={teamEnds({ teams }, season, goingIn?.colors)}
		>
			<div className="lh-gc-foot">
				<ByPeriod gid={gid} abbrevs={abbrevs} />
				<GoingOn gid={gid} pregame={game.spread} abbrevs={abbrevs} />
			</div>
		</Card>
	);
};

export const HubFinalGame = ({
	game,
	note,
	onStory,
	story,
}: {
	game: GameCardGame;
	// Its recap.
	note?: string;
	onStory?: () => void;
	story: HubStory | undefined;
}) => {
	const { season: currentSeason } = useLocal(["season"]);
	const season = game.season ?? currentSeason;
	const [home, away] = game.teams;
	const homeAbbrev = useBrand(home).abbrev;
	const series = useSeries(game, season, true);
	const ot = helpers.overtimeText(game.overtimes, game.numPeriods);
	const short = useMemo(() => shortStory(note ?? ""), [note]);
	const headline = story?.headline ?? parseStory(note ?? "")?.headline;
	const manOf = (t: (typeof game.teams)[number]): CardMan | undefined => {
		if (story?.man?.tid === t.tid) {
			const p = story.man;
			return {
				pid: p.pid,
				name: p.name,
				cols: bigNumbers(p).slice(0, 3),
			};
		}
		const best = topGameScore(t.players);
		return best
			? { pid: best.p.pid, name: best.p.name, cols: best.cols }
			: undefined;
	};
	return (
		<Card
			cover={
				<a
					className="hub-game-cover"
					href={
						isAllStarCard(game)
							? helpers.leagueUrl(["game_log", "special", season, game.gid])
							: boxUrl(homeAbbrev, home.tid, season, game.gid)
					}
					title="Box score"
					aria-label="Box score"
				/>
			}
			foot={series?.text ? <Foot series={series} /> : null}
			men={
				<Men
					men={[manOf(home), manOf(away)]}
					season={season}
					teams={game.teams}
				/>
			}
			mid={
				<>
					{series?.number ? <small>{series.number}</small> : null}
					<span className="hub-match-tag">Final{ot ? `/${ot}` : ""}</span>
					<Line game={game} played />
					{onStory ? (
						<button type="button" className="hub-game-story" onClick={onStory}>
							<StoryIcon />
							Story
						</button>
					) : null}
				</>
			}
			teams={teamEnds(game, season)}
		>
			{headline || short ? <Told head={headline} more={short} /> : null}
		</Card>
	);
};
