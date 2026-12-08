import { PHASE } from "../../../common/constants.ts";
import { idb } from "../../db/index.ts";
import { g, helpers, logEvent } from "../../util/index.ts";
import checkStatisticalFeatBaseball from "./checkStatisticalFeat.baseball.ts";
import checkStatisticalFeatBasketball from "./checkStatisticalFeat.basketball.ts";
import checkStatisticalFeatFootball from "./checkStatisticalFeat.football.ts";
import checkStatisticalFeatHockey from "./checkStatisticalFeat.hockey.ts";
import type {
	Conditions,
	GamePlayer,
	GameResults,
} from "../../../common/types.ts";
import getWinner from "../../../common/getWinner.ts";
import formatScoreWithShootout from "../../../common/formatScoreWithShootout.ts";
import { bySport } from "../../../common/sportFunctions.ts";
import { isAllStarGame } from "../../../common/specialGames.ts";

// A game of the save's other league, the college level (collegeLevel/sim.ts):
// its feats are found and kept the same way, by its own rules. Its season,
// whether it was a postseason game, its game length (its rules, while a line
// is checked), its schools' names and links, and how its news is told.
export type FeatLevel = {
	season: number;
	playoffs: boolean;
	numPeriods: number;
	withRules: <T>(run: () => T) => T;
	// A team in a game log URL, and its name after "a win over the".
	teamUrlPart: (tid: number) => string;
	teamName: (tid: number) => string;
	logEvent: (event: {
		type: "playerFeat";
		text: string;
		pids: number[];
		tids: number[];
		score: number;
	}) => Promise<unknown>;
};

// (Basketball's takes whether it's a postseason game, for a level's games:
// the others' ignore it.)
const checkPlayer: (
	p: Parameters<typeof checkStatisticalFeatBaseball>[0],
	teamStat: any,
	playoffs: boolean,
) => ReturnType<typeof checkStatisticalFeatBaseball> = bySport({
	baseball: checkStatisticalFeatBaseball,
	basketball: checkStatisticalFeatBasketball,
	football: checkStatisticalFeatFootball,
	hockey: checkStatisticalFeatHockey,
});

const checkStatisticalFeat = async (
	pid: number,
	tid: number,
	p: GamePlayer,
	results: GameResults,
	conditions: Conditions,
	level?: FeatLevel,
) => {
	const minFactor = helpers.quarterLengthFactor();
	if (minFactor <= 0.01) {
		// Skip for very short games
		return;
	}

	const allStarGame = isAllStarGame(results.team[0].id, results.team[1].id);

	const logFeat = async (text: string, score: number) => {
		if (level) {
			await level.logEvent({
				type: "playerFeat",
				text,
				pids: [pid],
				tids: [tid],
				score,
			});
			return;
		}

		let allStars;

		if (allStarGame) {
			allStars = await idb.cache.allStars.get(g.get("season"));
		}

		let actualTid = tid;

		if (allStars) {
			// Fix team ID to actual team, not All-Star team
			const indTeam = tid === results.team[0].id ? 0 : 1;
			const entry = allStars.teams[indTeam].find((p2) => p2.pid === pid);

			if (entry) {
				actualTid = entry.tid;
			}
		}

		logEvent(
			{
				type: "playerFeat",
				text,
				showNotification: actualTid === g.get("userTid"),
				pids: [pid],
				tids: [actualTid],
				score,
			},
			conditions,
		);
	};

	const [i, j] =
		results.team[0].id === tid ? ([0, 1] as const) : ([1, 0] as const);

	const playoffs = level ? level.playoffs : g.get("phase") === PHASE.PLAYOFFS;
	const { score, feats } = (level?.withRules ?? ((run) => run()))(() =>
		checkPlayer(p, results.team[i].stat, playoffs),
	);

	const winner = getWinner([results.team[0].stat, results.team[1].stat]);
	if (feats) {
		const won = winner === i;
		const tied = winner === -1;
		const featTextArr = Object.keys(feats).map((stat) => {
			// Hacky way to convert "1 assists" into "an assist"
			if (feats[stat] === 1 && stat.endsWith("s")) {
				const singular = stat.slice(0, -1);
				const vowels = ["a", "e", "i", "o", "u"];
				return `${vowels.includes(singular[0]!) ? "an" : "a"} ${singular}`;
			}

			return `${feats[stat]} ${stat}`;
		});
		const season = level ? level.season : g.get("season");
		let featText = `<a href="${helpers.leagueUrl(["player", pid])}">${
			p.name
		}</a> had <a href="${helpers.leagueUrl([
			"game_log",
			level
				? level.teamUrlPart(tid)
				: (g.get("teamInfoCache")[tid]?.abbrev ?? "special"),
			season,
			results.gid,
		])}">`;

		for (let k = 0; k < featTextArr.length; k++) {
			if (featTextArr.length > 1 && k === featTextArr.length - 1) {
				featText += " and ";
			}

			featText += featTextArr[k];

			if (featTextArr.length > 2 && k < featTextArr.length - 2) {
				featText += ", ";
			}
		}

		const scoreText = formatScoreWithShootout(
			results.team[i].stat,
			results.team[j].stat,
		);

		const endPart = allStarGame
			? `${tied ? "tie" : won ? "win" : "loss"} in the All-Star Game`
			: `${tied ? "tie with the" : won ? "win over the" : "loss to the"} ${
					level
						? level.teamName(results.team[j].id)
						: g.get("teamInfoCache")[results.team[j].id]?.name
				}`;
		featText += `</a> in ${
			results.team[i].stat.pts.toString().charAt(0) === "8" ? "an" : "a"
		} ${scoreText} ${endPart}.`;

		await logFeat(featText, score);

		const result = tied ? "T" : won ? "W" : "L";

		await idb.cache.playerFeats.add({
			pid,
			name: p.name,
			pos: p.pos,
			season,
			tid,
			oppTid: results.team[j].id,
			playoffs,
			gid: results.gid,
			stats: p.stat,
			score: scoreText,
			overtimes: results.overtimes,
			numPeriods: level ? level.numPeriods : g.get("numPeriods"),
			result,
		});
	}

	return !!feats;
};

export default checkStatisticalFeat;
