import { idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";
import type {
	ScheduleGame,
	ScheduleGameWithoutKey,
} from "../../../common/types.ts";
import addDaysToSchedule from "./addDaysToSchedule.ts";
import { PHASE } from "../../../common/constants.ts";
import { isFinals } from "./isFinals.ts";
import { setTips } from "./setTips.ts";
import { recomputeLocalUITeamOvrs } from "../../util/recomputeLocalUITeamOvrs.ts";
import { collegeDayOf, collegeGidRange } from "../../../common/college.ts";
import type {
	CollegeScheduleGame,
	CollegeScheduleRow,
} from "../../../common/collegeTypes.ts";

const makePlayoffsKey = (game: ScheduleGameWithoutKey) =>
	JSON.stringify([game.homeTid, game.awayTid]);

/**
 * Save the schedule to the database, overwriting what's currently there.
 *
 * @param {Array} tids A list of lists, each containing the team IDs of the home and
        away teams, respectively, for every game in the season, respectively.
 * @return {Promise}
 */
const setSchedule = async (
	tids: [number, number][],
	// The night of each game, parallel to tids, on a calendar schedule.
	dates?: (string | undefined)[],
	// The college level's season (newCalendarSchedule's `college`): what
	// else each game's row keeps, parallel to tids.
	college?: CollegeScheduleRow[],
) => {
	if (college) {
		await setCollegeSchedule(tids, dates, college);
		return;
	}

	const playoffs = g.get("phase") === PHASE.PLAYOFFS;

	const oldPlayoffGames: Record<string, ScheduleGame> = {};
	if (playoffs) {
		// If live simming an individual playoff game, setSchedule gets called afterwards with the remaining games that day. But that means it forgets forceWin! So we need to keep track of old forceWin values. Same with gid, which messes with LeagueTopBar if it changes.
		const oldSchedule = await idb.cache.schedule.getAll();

		for (const game of oldSchedule) {
			const key = makePlayoffsKey(game);
			oldPlayoffGames[key] = game;
		}
	}

	await idb.cache.schedule.clear();

	const finals = playoffs && (await isFinals());

	const schedule = addDaysToSchedule(
		tids.map(([homeTid, awayTid], i) => ({
			homeTid,
			awayTid,
			date: dates?.[i],
		})),
		await idb.cache.games.getAll(),
	);
	for (const game of schedule) {
		if (playoffs) {
			const key = makePlayoffsKey(game);
			if (oldPlayoffGames[key]) {
				game.day = oldPlayoffGames[key].day;
				game.gid = oldPlayoffGames[key].gid;
				game.forceWin = oldPlayoffGames[key].forceWin;
				if (oldPlayoffGames[key].date !== undefined) {
					game.date = oldPlayoffGames[key].date;
				} else {
					delete game.date;
				}
				// (Its tip as set with the whole night - not again with what's
				// left of it after a game watched live.)
				if (oldPlayoffGames[key].tip !== undefined) {
					game.tip = oldPlayoffGames[key].tip;
				}
			}

			// Track if game is a finals game or not, used along with neutralSite
			if (finals) {
				game.finals = true;
			}
		}
	}

	await idb.cache.schedule.addAll(schedule);

	// Each game's tip time.
	await setTips();

	await recomputeLocalUITeamOvrs();
};

// The college level's rows of the store, in place of its last season's: kept
// apart from the pros' (which aren't touched) by their gids, from the
// season's first college one, each on its college night.
const setCollegeSchedule = async (
	tids: [number, number][],
	dates: (string | undefined)[] | undefined,
	college: CollegeScheduleRow[],
) => {
	const season = g.get("season");
	await idb.cache.clearCollegeSchedule();
	const schedule = addDaysToSchedule(
		tids.map(([homeTid, awayTid], i) => ({
			homeTid,
			awayTid,
			date: dates?.[i],
		})),
		undefined,
		(date) => collegeDayOf(season, date),
	);
	const [firstGid] = collegeGidRange(season);
	await idb.cache.schedule.addAll(
		schedule.map((game, i): CollegeScheduleGame => ({
			...game,
			gid: firstGid + i,
			...college[i]!,
		})),
	);
};

export default setSchedule;
