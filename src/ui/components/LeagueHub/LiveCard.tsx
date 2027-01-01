import clsx from "clsx";
import type { ReactNode } from "react";
import { statusLines } from "../../../common/liveGameStatus.ts";
import type {
	LiveGameFacts,
	LiveGameLeader,
	NationalTag as NationalTagType,
} from "../../../common/types.ts";
import {
	useLiveFacts,
	useLiveGame,
	useLiveGoingIn,
	useLivePts,
} from "../../hooks/useLiveGames.ts";
import { useLocal } from "../../util/local.ts";
import { Excitement } from "../Excitement.tsx";
import { NationalTag } from "../NationalTag.tsx";
import { BetLink } from "../Sportsbook/BetLink.tsx";
import { useAllTeamColors } from "../TeamBanner.tsx";
import { Watchers } from "../Watchers.tsx";
import {
	allStarTeamsUrl,
	colorwayVars,
	isAllStarCard,
	PhonePlayers,
	SeriesTag,
	seriesUrl,
	Side,
	TeamLeaders,
	TeamWords,
	tourneyUrl,
	useBrand,
	type PhonePlayer,
} from "./GameCard.tsx";
import { useHubContext } from "./hubTeams.ts";
import { seriesLine } from "./seriesLine.ts";
import { spreadLine } from "./spreadLine.ts";
import {
	PlayIcon,
	ToWatch,
	toWatchLine,
	type UpcomingCardGame,
	type UpcomingCardTeam,
} from "./UpcomingCard.tsx";

// A GAME BEING PLAYED LIVE, on the played game's card (GameCard): each half in
// its team's colors with the score as it stands, and on the tab between them
// the quarter, the clock, the live spread and how exciting it is. Hung from its foot, watch it (the whole card
// does). Under it, the score by quarter and what's going
// on; beside it all (on a phone, under it), each team's top scorers so far.
//
// The clock moves every second and the rest doesn't: each part of it listens
// for its own (see hooks/useLiveGames.ts).

type Side01 = 0 | 1;

const LiveWords = ({
	gid,
	t,
	i,
}: {
	gid: number;
	t: UpcomingCardTeam;
	i: Side01;
}) => {
	const pts = useLivePts(gid);
	return (
		<TeamWords
			t={{
				...t,
				pts: pts?.[i],
				playoffs: t.playoffs && {
					seed: t.playoffs.seed,
					won: t.playoffs.won ?? 0,
					lost: 0,
				},
			}}
			side={i === 0 ? "home" : "away"}
			lost={!!pts && pts[i] < pts[i === 0 ? 1 : 0]}
		/>
	);
};

const LiveClock = ({ gid }: { gid: number }) => {
	const game = useLiveGame(gid);
	return (
		<div className="lh-gc-final lh-gc-clock">
			{(game ? statusLines(game) : ["Live"]).map((line) => (
				<span key={line}>{line}</span>
			))}
		</div>
	);
};

// The spread from here - the pregame one, where a game has no live one - and
// how exciting it is, over who's watching.
export const LiveLine = ({
	gid,
	bet,
	pregame,
	abbrevs,
}: {
	gid: number;
	bet: boolean;
	pregame: number | undefined;
	abbrevs: [string, string];
}) => {
	const live = useLiveFacts(gid, (facts) => facts.spread);
	const line = spreadLine(live ?? pregame, ...abbrevs);
	return (
		<>
			<div className="lh-gc-line lh-gc-line-live">
				{bet ? (
					<BetLink gid={gid}>
						{line ? (
							<span
								title={live === undefined ? "Pregame spread" : "Live spread"}
							>
								{line}
							</span>
						) : null}
					</BetLink>
				) : null}
				<Excitement gid={gid} />
			</div>
			<Watchers gid={gid} />
		</>
	);
};

const periodLabel = (i: number, numPeriods: number) =>
	i < numPeriods
		? `${i + 1}`
		: i === numPeriods
			? "OT"
			: `${i + 1 - numPeriods}OT`;

export const ByPeriod = ({
	gid,
	abbrevs,
}: {
	gid: number;
	abbrevs: [string, string];
}) => {
	const { numPeriods } = useLocal(["numPeriods"]);
	const byPeriod = useLiveFacts(gid, (facts) => facts.byPeriod);
	if (!byPeriod) {
		return null;
	}
	const periods = Math.max(numPeriods, byPeriod[0].length);
	return (
		<table className="lh-gc-periods">
			<thead>
				<tr>
					<th />
					{Array.from({ length: periods }, (_, i) => (
						<th key={i}>{periodLabel(i, numPeriods)}</th>
					))}
				</tr>
			</thead>
			<tbody>
				{([1, 0] as const).map((side) => (
					<tr key={side}>
						<th>{abbrevs[side]}</th>
						{Array.from({ length: periods }, (_, i) => (
							<td key={i}>{byPeriod[side][i]}</td>
						))}
					</tr>
				))}
			</tbody>
		</table>
	);
};

// ("a 10-2 run", "an 11-2 run")
const article = (pts: number) => (/^(8\d?|11|18)$/.test(`${pts}`) ? "an" : "a");

export const GoingOn = ({
	gid,
	pregame,
	abbrevs,
}: {
	gid: number;
	pregame: number | undefined;
	abbrevs: [string, string];
}) => {
	const facts = useLiveFacts(
		gid,
		({ run, biggestLead, leadChanges, spread }) => ({
			run,
			live: spread !== undefined,
			biggestLead,
			leadChanges,
		}),
	);
	if (!facts) {
		return null;
	}
	const { run, live, biggestLead, leadChanges } = facts;
	const opened = live ? spreadLine(pregame, ...abbrevs) : undefined;
	const lines: ReactNode[] = [];
	if (run) {
		lines.push(
			<b>
				{abbrevs[run.side]} on {article(run.pts[0])} {run.pts[0]}-{run.pts[1]}{" "}
				run
			</b>,
		);
	}
	if (biggestLead) {
		lines.push(`Biggest lead: ${abbrevs[biggestLead.side]} ${biggestLead.by}`);
	}
	if (leadChanges > 0) {
		lines.push(`${leadChanges} lead change${leadChanges === 1 ? "" : "s"}`);
	}
	if (opened) {
		lines.push(`Pregame: ${opened}`);
	}
	return (
		<div className="lh-gc-going">
			{lines.map((line, i) => (
				<div key={i}>{line}</div>
			))}
		</div>
	);
};

// A leader's line, the same columns all game (a game that doesn't keep the
// rest has only his points).
export const leaderCols = (man: LiveGameLeader): [string, string][] => {
	const cols: [string, string][] = [[`${man.pts}`, "PTS"]];
	if (man.trb !== undefined && man.ast !== undefined) {
		const stl = man.stl ?? 0;
		const blk = man.blk ?? 0;
		cols.push(
			[`${man.trb}`, "REB"],
			[`${man.ast}`, "AST"],
			[`${man.tp ?? 0}`, "3PM"],
			blk > stl ? [`${blk}`, "BLK"] : [`${stl}`, "STL"],
		);
	}
	return cols;
};

// (Once each team has one: till then, the men to watch.)
export const bothLeaders = ({ leaders }: LiveGameFacts) =>
	leaders[0].length > 0 && leaders[1].length > 0 ? leaders : undefined;

const LiveLeaders = ({
	gid,
	t,
	i,
	toWatch,
	season,
}: {
	gid: number;
	t: UpcomingCardTeam;
	i: Side01;
	toWatch: any;
	season: number;
}) => {
	const leaders = useLiveFacts(gid, (facts) => bothLeaders(facts)?.[i]);
	return leaders ? (
		<TeamLeaders
			t={t}
			players={leaders.map((man) => ({ p: man, cols: leaderCols(man) }))}
			season={season}
		/>
	) : (
		<ToWatch t={t} p={toWatch} season={season} />
	);
};

const LivePhonePlayers = ({
	gid,
	toWatch,
	season,
}: {
	gid: number;
	toWatch: [any, any] | undefined;
	season: number;
}) => {
	const leaders = useLiveFacts(gid, bothLeaders);
	const line = (i: Side01): PhonePlayer | undefined => {
		const man = leaders?.[i][0];
		return man
			? { p: man, cols: leaderCols(man).slice(0, 3) }
			: toWatchLine(toWatch?.[i]);
	};
	return <PhonePlayers away={line(1)} home={line(0)} season={season} />;
};

export const LiveCard = ({
	game,
	players,
	action,
	own,
	seriesLink = true,
}: {
	game: UpcomingCardGame;
	// Each team's best player going in, home first (see getTopPlayers).
	players?: [any, any];
	// Watch it (watchLiveAction).
	action: { title?: string; onClick: () => void };
	// The user's own team's game.
	own: boolean;
	// (Not on the series' own page.)
	seriesLink?: boolean;
}) => {
	const { season: currentSeason } = useLocal(["season"]);
	const season = game.season ?? currentSeason;
	const { gid } = game;
	const goingIn = useLiveGoingIn(gid);
	const allColors = useAllTeamColors();
	const hub = useHubContext();
	const [home, away] = game.teams;
	const homeBrand = useBrand(home);
	const awayBrand = useBrand(away);
	const abbrevs: [string, string] = [homeBrand.abbrev, awayBrand.abbrev];
	const allStars = isAllStarCard(game);
	const colorsOf = (tid: number, i: Side01) =>
		game.teams[i].branding?.colors ??
		hub?.teams[tid]?.colors ??
		goingIn?.colors?.[i] ??
		allColors?.[tid];
	const homeColors = colorsOf(home.tid, 0);
	const awayColors = colorsOf(away.tid, 1);
	const national: NationalTagType | undefined =
		game.national ?? goingIn?.national;
	const series = allStars
		? "All-Star Game"
		: game.tourney
			? game.tourney
			: home.playoffs?.won !== undefined && away.playoffs?.won !== undefined
				? seriesLine({
						won: [home.playoffs.won, away.playoffs.won],
						abbrevs,
						toWin: game.numGamesToWinSeries,
						upcoming: true,
					})
						?.filter((part) => part !== undefined)
						.join(" · ")
				: undefined;

	return (
		<div className="lh-gc lh-gc-live">
			<div className="lh-gc-row">
				<div className="lh-gc-main">
					<div
						className={clsx(
							"lh-gc-card",
							"lh-gc-played",
							"lh-gc-has-acts",
							series && "lh-gc-has-series",
							game.tourney && "lh-gc-has-tourney",
						)}
						style={colorwayVars(awayColors, homeColors)}
					>
						{/* The whole card watches it; the tab at its foot says so.
						Held (or hovered), its box score so far (util/linkPreview.ts),
						as a played card's link has its. */}
						<button
							type="button"
							className="lh-gc-cover"
							data-preview-game={gid}
							title={action.title}
							aria-hidden
							tabIndex={-1}
							onClick={action.onClick}
						/>
						<Side
							t={away}
							side="away"
							colors={awayColors}
							logo={awayBrand.logo}
						/>
						<LiveWords gid={gid} t={away} i={1} />
						{series ? (
							<SeriesTag
								text={series}
								href={
									allStars
										? allStarTeamsUrl(season)
										: game.tourney
											? tourneyUrl(season, game.tourneyPage)
											: seriesLink
												? seriesUrl(
														season,
														{ tid: home.tid, abbrev: homeBrand.abbrev },
														{ tid: away.tid, abbrev: awayBrand.abbrev },
													)
												: undefined
								}
								title={
									allStars
										? "All-Star teams"
										: game.tourney
											? "Bracket"
											: undefined
								}
							/>
						) : null}
						<div
							className={clsx("lh-gc-mid", national && "lh-gc-mid-national")}
						>
							{national ? (
								<div className="lh-gc-net">
									<NationalTag tag={national} />
								</div>
							) : null}
							<LiveClock gid={gid} />
							<LiveLine
								gid={gid}
								bet={!allStars}
								pregame={game.spread}
								abbrevs={abbrevs}
							/>
						</div>
						<LiveWords gid={gid} t={home} i={0} />
						<Side
							t={home}
							side="home"
							colors={homeColors}
							logo={homeBrand.logo}
						/>
						<div className={clsx("lh-gc-acts", own && "lh-gc-acts-own")}>
							<button
								type="button"
								data-preview-game={gid}
								title={action.title}
								onClick={action.onClick}
							>
								<PlayIcon />
								Watch live
							</button>
						</div>
					</div>
					<LivePhonePlayers gid={gid} toWatch={players} season={season} />
					<div className="lh-gc-foot">
						<ByPeriod gid={gid} abbrevs={abbrevs} />
						<GoingOn gid={gid} pregame={game.spread} abbrevs={abbrevs} />
					</div>
				</div>
				<div className="lh-gc-leaders">
					{([1, 0] as const).map((i) => (
						<LiveLeaders
							key={i}
							gid={gid}
							t={game.teams[i]}
							i={i}
							toWatch={players?.[i]}
							season={season}
						/>
					))}
				</div>
			</div>
		</div>
	);
};
