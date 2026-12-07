import { spreadLine } from "../../components/LeagueHub/spreadLine.ts";
import { recordText, seriesLine, seriesWins } from "./gamecast/seriesLine.ts";
import { ALL_STAR_GAME_TIDS } from "../../../common/specialGames.ts";
import type { NationalTag } from "../../../common/types.ts";
import type {
	GamecastInfo,
	PlayInGame,
} from "../../../worker/views/liveGameInfo.ts";

export type MatchupTeam = {
	tid: number;
	abbrev: string;
	region?: string;
	name?: string;
	imgURL?: string;
	imgURLSmall?: string;
	won?: number;
	lost?: number;
	tied?: number;
	otl?: number;
	playoffs?: { seed: number };
	// A school's Top 25 rank going in and conference record - and in a
	// tournament game, its seed.
	rank?: number;
	seed?: number;
	wonConf?: number;
	lostConf?: number;
	// An exhibition's side: the season it is from.
	season?: number;
	colors?: string[];
};

export type MatchupBoxScore = {
	gid: number;
	playoffs?: boolean;
	exhibition?: boolean;
	season?: number;
	// Box score order: home first.
	teams: [MatchupTeam, MatchupTeam];
	// The pregame line, home's side (Game.spread).
	spread?: number;
	gamecast?: GamecastInfo;
	national?: NationalTag;
	// A college tournament game's tournament, region and round
	// (collegeLevel/tourneyGames.ts).
	tourney?: string;
};

// The regular season's meetings so far: "CLE leads season series 2-1",
// "Season series tied 1-1" - nothing before they've met.
export const seasonSeriesText = (
	info: GamecastInfo | undefined,
	// Away first.
	teams: [MatchupTeam, MatchupTeam],
): string | undefined => {
	if (!info || info.series.length === 0) {
		return undefined;
	}
	const w = seriesWins(info, teams[0].tid, teams[1].tid, true);
	if (w[0] + w[1] === 0) {
		return undefined;
	}
	return w[0] === w[1]
		? `Season series tied ${w[0]}-${w[1]}`
		: recordText(w, teams).replace(" leads ", " leads season series ");
};

// THE LIVE GAME HEADER'S FACTS (see MatchupLine), under the teams: the
// spread, the over/under, and the series - a playoff game's, or the season's.
export const matchupFacts = (boxScore: MatchupBoxScore): string[] => {
	const [home, away] = boxScore.teams;
	const facts: string[] = [];
	const spread = spreadLine(boxScore.spread, home.abbrev, away.abbrev);
	if (spread) {
		facts.push(spread);
	}
	const total = boxScore.gamecast?.total;
	if (total !== undefined) {
		facts.push(`O/U ${total}`);
	}
	// (A play-in game: the seeds are by the teams already.)
	const series = !boxScore.playoffs
		? seasonSeriesText(boxScore.gamecast, [away, home])
		: boxScore.gamecast?.playIn
			? "Play-In"
			: seriesLine(boxScore.gamecast, true, [away, home]);
	if (series) {
		facts.push(series);
	}
	return facts;
};

// A play-in game's stakes, as the broadcast puts them: the top two play for
// the higher of the two spots, the bottom two to stay alive, the last game
// for the last spot.
export const playInStakes = (playIn: PlayInGame): string | undefined => {
	if (playIn.stage === 1) {
		return "Loser is out";
	}
	return playIn.spot !== undefined
		? `Winner is the ${playIn.spot} seed`
		: undefined;
};

// THE LIVE GAME HEADER'S MIDDLE (see MatchupLine): what game it is, its
// season first - "2026 1st round · Game 3", "2026 Play-In", "2026 Regular
// season" (not an exhibition's: its sides' own seasons are by their
// names) - over its facts: where the
// series stands going in (a playoff series, the play-in's stakes, the
// season's meetings), the line and the total. `series` and `lines` apart,
// so a narrow header can put each on a line of its own.
export const matchupBar = (
	boxScore: MatchupBoxScore,
): { kind: string; series?: string; lines: string[] } => {
	const [home, away] = boxScore.teams;
	const ofSeason = (kind: string) =>
		boxScore.season !== undefined ? `${boxScore.season} ${kind}` : kind;
	const allStar = (ALL_STAR_GAME_TIDS as readonly number[]).includes(home.tid);
	if (allStar) {
		return { kind: ofSeason("All-Star Game"), lines: [] };
	}
	if (boxScore.exhibition) {
		// (An intrasquad scrimmage's two squads are from no season.)
		return {
			kind:
				home.season !== undefined || away.season !== undefined
					? "Exhibition"
					: "Intrasquad scrimmage",
			lines: [],
		};
	}
	const info = boxScore.gamecast;
	const lines: string[] = [];
	const spread = spreadLine(boxScore.spread, home.abbrev, away.abbrev);
	if (spread) {
		lines.push(spread);
	}
	if (info?.total !== undefined) {
		lines.push(`O/U ${info.total}`);
	}
	// A college tournament game: the tournament, its region and the round.
	if (boxScore.tourney) {
		return { kind: ofSeason(boxScore.tourney), lines };
	}
	if (!boxScore.playoffs) {
		return {
			kind: ofSeason("Regular season"),
			series: seasonSeriesText(info, [away, home]),
			lines,
		};
	}
	if (info?.playIn) {
		return {
			kind: ofSeason("Play-In"),
			series: playInStakes(info.playIn),
			lines,
		};
	}
	// The round and which game of it, BBGM's "DAL leads series 1-0" going in.
	const round = info?.bracket?.find((r) => r.series.some((s) => s.now));
	const k = info ? info.series.findIndex((s) => s.now) : -1;
	const kind = ofSeason(
		[round?.name, k >= 0 ? `Game ${k + 1}` : undefined]
			.filter((x) => x !== undefined && x !== "")
			.join(" · ") || "Playoffs",
	);
	let series: string | undefined;
	if (info) {
		const w = seriesWins(info, away.tid, home.tid, true);
		if (w[0] + w[1] > 0) {
			series =
				w[0] === w[1]
					? `Series tied ${w[0]}-${w[1]}`
					: recordText(w, [away, home]).replace(" leads ", " leads series ");
		}
	}
	return { kind, series, lines };
};
