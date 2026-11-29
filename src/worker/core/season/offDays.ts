import { isOffDay } from "../../../common/specialGames.ts";
import { idb } from "../../db/index.ts";

// DATES WITH NO GAMES ARE SKIPPED. On the NBA calendar a sim day is a night
// with games: the league goes from Monday's games straight to Wednesday's,
// and Tuesday's days are counted at Wednesday's countdown (calendarTicks.ts),
// so an injury heals by every date passed all the same.
//
// For a few days (from change 561, Nov 24 2026) a season was built with a
// schedule row for each empty date (OFF_DAY_TIDS), lived as a day of its
// own. A season built then still has them: they're left out of every read
// of the schedule (getSchedule, the date the league is on, the days left),
// and the sim deletes them before it plays a night, riding that night's
// changeset to every device in a shared league.

// The rows of the schedule that are a date with no games.
export const leftoverOffDays = async () =>
	(await idb.cache.schedule.getAll()).filter((game) =>
		isOffDay(game.homeTid, game.awayTid),
	);

// Deletes them. The gids deleted.
export const sweepOffDays = async () => {
	const gids = (await leftoverOffDays()).map((game) => game.gid);
	for (const gid of gids) {
		await idb.cache.schedule.delete(gid);
	}
	return gids;
};
