import { sidOfTid } from "../../../common/college.ts";
import type {
	CollegeGame,
	SchoolSeason,
} from "../../../common/collegeTypes.ts";
import { idb } from "../../db/index.ts";
import { getCollegeGame, getSchoolSeason, putSchoolSeason } from "./read.ts";

// Notes on a school's season (its roster page) and on a college game (its box
// score), as BBGM keeps them on a pro team's season and a pro game, and the
// Notes page lists them with the pro ones.

const setOn = (row: { note?: string; noteBool?: 1 }, note: string) => {
	if (note === "") {
		delete row.note;
		delete row.noteBool;
	} else {
		row.note = note;
		row.noteBool = 1;
	}
};

// (Setting one is the pro setNote: schools' seasons are pro team seasons and
// college games pro games.)

export const getCollegeGamesWithNotes = async (): Promise<CollegeGame[]> =>
	(
		(await idb.merged.games.getAll({ collegeNote: true })) as CollegeGame[]
	).sort((a, b) => a.gid - b.gid);

export const getSchoolSeasonsWithNotes = async (): Promise<SchoolSeason[]> =>
	(
		(await idb.merged.teamSeasons.getAll({
			note: true,
			college: true,
		})) as unknown as SchoolSeason[]
	).sort((a, b) => a.season - b.season || a.tid - b.tid);

// The Notes page's Clear all: the college ones of that kind too. Returns how
// to put them back (the undo).
export const clearCollegeNotes = async (type: "game" | "teamSeason") => {
	if (type === "game") {
		const games = await getCollegeGamesWithNotes();
		const notes = games.map((game) => [game.gid, game.note!] as const);
		for (const game of games) {
			setOn(game, "");
			await idb.cache.games.put(game);
		}
		return async () => {
			for (const [gid, note] of notes) {
				const game = await getCollegeGame(gid);
				if (game) {
					setOn(game, note);
					await idb.cache.games.put(game);
				}
			}
		};
	}
	const rows = await getSchoolSeasonsWithNotes();
	const notes = rows.map(
		(ss) => [sidOfTid(ss.tid), ss.season, ss.note!] as const,
	);
	for (const ss of rows) {
		setOn(ss, "");
		await putSchoolSeason(ss);
	}
	return async () => {
		for (const [sid, season, note] of notes) {
			const ss = await getSchoolSeason(sid, season);
			if (ss) {
				setOn(ss, note);
				await putSchoolSeason(ss);
			}
		}
	};
};
