import clsx from "clsx";
import type { ReactNode } from "react";
import { schoolConfRecord } from "../../../common/collegeTypes.ts";
import getWinner from "../../../common/getWinner.ts";
import { showTeamOvr } from "../../../common/teamRatings.ts";
import { formatTip } from "../../../common/tipTimes.ts";
import type { HubPreview } from "../../../worker/util/gamePreviews.ts";
import type { HubStory } from "../../../worker/views/dailyScheduleHub.ts";
import { helpers } from "../../util/helpers.ts";
import { useLocal } from "../../util/local.ts";
import { NationalTag } from "../NationalTag.tsx";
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
// that it's over, then its headline, the two men's numbers, and its line with
// what there is to do about it: watch it, sim it, or go through its story.
// The hub's front has the night's biggest the same way, only bigger
// (HubTop.tsx's Lead), and never both.

// --- What the card and the lead share ----------------------------------------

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

// Its line, and what there is to do about it.
export const GameFoot = ({
	actions,
	game,
	onStory,
	played = false,
	season,
}: {
	actions?: UpcomingCardActions;
	game: AnyGame;
	onStory?: () => void;
	played?: boolean;
	season: number;
}) => {
	const [home, away] = game.teams;
	const series = useSeries(game, season, played);
	const line = spreadLine(
		game.spread,
		useBrand(home).abbrev,
		useBrand(away).abbrev,
	);
	const buttons = onStory ? (
		<button type="button" onClick={onStory}>
			<StoryIcon />
			Story
		</button>
	) : actions ? (
		<>
			<button
				type="button"
				disabled={actions.disabled}
				onClick={actions.onWatch}
			>
				<PlayIcon />
				Watch
			</button>
			<button type="button" disabled={actions.disabled} onClick={actions.onSim}>
				<SimIcon />
				Sim
			</button>
		</>
	) : null;
	if (!series?.text && !line && game.total === undefined && !buttons) {
		return null;
	}
	return (
		<div className="hub-foot">
			<span className="hub-foot-lines">
				{series?.text ? <a href={series.href}>{series.text}</a> : null}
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
			</span>
			{buttons ? (
				<span
					className={clsx("hub-foot-acts", { "hub-foot-own": actions?.own })}
					title={actions?.title}
				>
					{buttons}
				</span>
			) : null}
		</div>
	);
};

// --- The card ----------------------------------------------------------------

type CardMan = { pid: number; name: string; cols: [string, string][] };

const Half = ({
	home,
	lost,
	man,
	season,
	t,
}: {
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
	const colors = useColorsOf()(t.tid);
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
				href={helpers.leagueUrl(["roster", `${brand.abbrev}_${t.tid}`, season])}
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
	men: [homeMan, awayMan],
	mid,
	season,
}: {
	foot: ReactNode;
	game: AnyGame;
	headline: ReactNode;
	// Home's first.
	men: [CardMan | undefined, CardMan | undefined];
	// Over the seam: when it is, or that it's over.
	mid: ReactNode;
	season: number;
}) => {
	const [home, away] = game.teams;
	const winner =
		home.pts !== undefined && away.pts !== undefined
			? getWinner([{ pts: home.pts }, { pts: away.pts }])
			: undefined;
	return (
		<article className="hub-game">
			<div className="hub-game-band">
				<Half
					t={away}
					home={false}
					lost={winner === 0}
					man={awayMan}
					season={season}
				/>
				<Half t={home} home lost={winner === 1} man={homeMan} season={season} />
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
			foot={<GameFoot actions={actions} game={game} season={season} />}
			game={game}
			headline={
				preview && !preview.plain ? (
					<div>
						<h3 className="hub-game-head">{preview.headline}</h3>
						{preview.also ? (
							<div className="hub-game-more">
								{preview.also
									.slice(0, 2)
									.map((says) => `${says}.`)
									.join(" ")}
							</div>
						) : null}
					</div>
				) : null
			}
			men={[
				pickMan(home.tid, said, players?.[0]),
				pickMan(away.tid, said, players?.[1]),
			]}
			mid={
				<span className="hub-game-mid">
					{series?.number ? <small>{series.number}</small> : null}
					<span>
						{game.tip === undefined ? when : `${formatTip(game.tip)} ET`}
					</span>
					{game.national ? <NationalTag tag={game.national} /> : null}
				</span>
			}
			season={season}
		/>
	);
};

export const HubFinalGame = ({
	children,
	game,
	onStory,
	story,
}: {
	// Its recap, under its headline.
	children?: ReactNode;
	game: GameCardGame;
	onStory?: () => void;
	story: HubStory | undefined;
}) => {
	const { season: currentSeason } = useLocal(["season"]);
	const season = game.season ?? currentSeason;
	const [home, away] = game.teams;
	const homeAbbrev = useBrand(home).abbrev;
	const series = useSeries(game, season, true);
	const ot = helpers.overtimeText(game.overtimes, game.numPeriods);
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
			foot={<GameFoot game={game} onStory={onStory} played season={season} />}
			game={game}
			headline={
				children ??
				(story ? <h3 className="hub-game-head">{story.headline}</h3> : null)
			}
			men={[manOf(home), manOf(away)]}
			mid={
				<a
					className="hub-game-mid"
					href={boxUrl(homeAbbrev, home.tid, season, game.gid)}
					title="Box score"
				>
					{series?.number ? <small>{series.number}</small> : null}
					<span>Final{ot ? `/${ot}` : ""}</span>
				</a>
			}
			season={season}
		/>
	);
};

// (The recap under its own headline without the score: the card has that.)
export const underHeadline = (note: string, headline: string | undefined) => {
	if (headline === undefined) {
		return note;
	}
	const lines = note.split("\n");
	const i = lines.findIndex((line) => line.trim() !== "");
	return i < 0 ? note : [headline, ...lines.slice(i + 1)].join("\n");
};
