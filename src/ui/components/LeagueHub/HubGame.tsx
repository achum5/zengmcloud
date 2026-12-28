import clsx from "clsx";
import { useMemo, type ReactNode } from "react";
import { schoolConfRecord } from "../../../common/collegeTypes.ts";
import getWinner from "../../../common/getWinner.ts";
import { showTeamOvr } from "../../../common/teamRatings.ts";
import { formatTip } from "../../../common/tipTimes.ts";
import type { HubPreview } from "../../../worker/util/gamePreviews.ts";
import type { HubStory } from "../../../worker/views/dailyScheduleHub.ts";
import { helpers } from "../../util/helpers.ts";
import { useLocal } from "../../util/local.ts";
import { NationalTag } from "../NationalTag.tsx";
import { BetLink } from "../Sportsbook/BetLink.tsx";
import {
	bigNumbers,
	boxUrl,
	lastName,
	PicLogo,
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

// ONE OF THE NIGHT'S GAMES, ALL OF IT ON ONE CARD: each side's best man on
// his team's color with its record (or its points) by him, when it tips or
// that it's over, its line and its story, then its headline, the two men's
// numbers, and to watch it or sim it.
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

// Its line, under when it tips or by its Final: up in its teams' colors.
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
	series,
}: {
	actions?: UpcomingCardActions;
	series: ReturnType<typeof useSeries>;
}) =>
	series?.text || actions ? (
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
		</div>
	) : null;

// --- The card ----------------------------------------------------------------

type CardMan = { pid: number; name: string; cols: [string, string][] };

const Half = ({
	allStars,
	home,
	lost,
	man,
	season,
	t,
}: {
	allStars: boolean;
	home: boolean;
	lost?: boolean;
	man: CardMan | undefined;
	season: number;
	t: Team;
}) => {
	const { challengeNoRatings, hideTeamRatings } = useLocal([
		"challengeNoRatings",
		"hideTeamRatings",
	]);
	const brand = useBrand(t);
	const colorsOf = useColorsOf();
	const colors = t.branding?.colors ?? colorsOf(t.tid);
	const conf = t.playoffs ? undefined : schoolConfRecord(t);
	const played = t.pts !== undefined;
	return (
		<div
			className={clsx("hub-game-half", {
				"hub-game-home": home,
				"hub-game-lost": lost,
			})}
			style={teamVars(colors)}
		>
			<PicLogo url={brand.logo} />
			{man ? (
				<a
					className="hub-pic-man"
					href={helpers.leagueUrl(["player", man.pid])}
					title={man.name}
				>
					<Picture lazy pid={man.pid} season={season} tid={t.tid} />
				</a>
			) : (
				<span className="hub-game-logo">
					<Logo url={brand.logo} size={56} />
				</span>
			)}
			<a
				className="hub-game-words"
				href={
					allStars
						? allStarTeamsUrl(season)
						: helpers.leagueUrl(["roster", `${brand.abbrev}_${t.tid}`, season])
				}
			>
				<span className="hub-game-region">
					<RankTag rank={t.rank} seed={t.seed} />
					{brand.region}
				</span>
				<span
					className={clsx("hub-game-name", {
						"hub-game-name-long": brand.name.length >= 8,
						"hub-game-name-xlong": brand.name.length >= 11,
					})}
				>
					{brand.name}
				</span>
				{played ? <span className="hub-game-pts">{t.pts}</span> : null}
				<span className="hub-game-record">
					<b>{recordOf(t)}</b>
					{!played && conf !== undefined ? <span>{conf}</span> : null}
					{!played &&
					t.ovr !== undefined &&
					showTeamOvr({ challengeNoRatings, hideTeamRatings }) ? (
						<span>{t.ovr} ovr</span>
					) : null}
				</span>
			</a>
		</div>
	);
};

const ManLine = ({ man }: { man: CardMan }) => (
	<a href={helpers.leagueUrl(["player", man.pid])}>
		<b>{lastName(man.name)}</b>
		<span>
			{man.cols.map(([value, label]) => (
				<span key={label}>
					{value} <small>{label}</small>
				</span>
			))}
		</span>
	</a>
);

const Card = ({
	foot,
	game,
	headline,
	href,
	men: [homeMan, awayMan],
	mid,
	season,
}: {
	foot: ReactNode;
	game: AnyGame;
	headline: ReactNode;
	// The game's own page: all of the card goes there, but for what has a place
	// of its own to go to (its teams, its men, its series, its story).
	href?: string;
	// Home's first.
	men: [CardMan | undefined, CardMan | undefined];
	// Over the seam: when it is or that it's over, its line, its story.
	mid: ReactNode;
	season: number;
}) => {
	const [home, away] = game.teams;
	const allStars = isAllStarCard(game);
	const winner =
		home.pts !== undefined && away.pts !== undefined
			? getWinner([{ pts: home.pts }, { pts: away.pts }])
			: undefined;
	return (
		<article className={clsx("hub-game", { "hub-game-linked": href })}>
			{href ? (
				<a
					className="hub-game-cover"
					href={href}
					title="Box score"
					aria-label="Box score"
				/>
			) : null}
			<div className="hub-game-band">
				<Half
					t={away}
					allStars={allStars}
					home={false}
					lost={winner === 0}
					man={awayMan}
					season={season}
				/>
				<Half
					t={home}
					allStars={allStars}
					home
					lost={winner === 1}
					man={homeMan}
					season={season}
				/>
				{mid}
			</div>
			<div className="hub-game-body">
				{headline}
				{awayMan || homeMan ? (
					<div className="hub-game-men">
						<div>{awayMan ? <ManLine man={awayMan} /> : null}</div>
						<div>{homeMan ? <ManLine man={homeMan} /> : null}</div>
					</div>
				) : null}
				{foot}
			</div>
		</article>
	);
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
			game={game}
			headline={
				preview ? (
					<div>
						<h3 className="hub-game-head">{preview.headline}</h3>
						<div className="hub-game-more">{preview.text}</div>
					</div>
				) : null
			}
			men={[
				pickMan(home.tid, said, players?.[0]),
				pickMan(away.tid, said, players?.[1]),
			]}
			mid={
				<span className="hub-game-mid hub-game-tip">
					<span className="hub-game-when">
						{series?.number ? <small>{series.number}</small> : null}
						<span>
							{game.tip === undefined ? when : `${formatTip(game.tip)} ET`}
						</span>
						{game.national ? <NationalTag tag={game.national} /> : null}
					</span>
					<Line game={game} played={false} />
				</span>
			}
			season={season}
		/>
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
			foot={<Foot series={series} />}
			game={game}
			headline={
				<div>
					{headline ? <h3 className="hub-game-head">{headline}</h3> : null}
					{short ? <div className="hub-game-more">{short}</div> : null}
				</div>
			}
			href={
				isAllStarCard(game)
					? helpers.leagueUrl(["game_log", "special", season, game.gid])
					: boxUrl(homeAbbrev, home.tid, season, game.gid)
			}
			men={[manOf(home), manOf(away)]}
			mid={
				<>
					<span className="hub-game-mid hub-game-over">
						{series?.number ? <small>{series.number}</small> : null}
						<span>Final{ot ? `/${ot}` : ""}</span>
						<Line game={game} played />
					</span>
					{onStory ? (
						<button type="button" className="hub-game-story" onClick={onStory}>
							<StoryIcon />
							Story
						</button>
					) : null}
				</>
			}
			season={season}
		/>
	);
};
