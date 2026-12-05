import {
	isCollegeGid,
	isSchoolTid,
	sidOfTid,
} from "../../../common/college.ts";
import type {
	CollegeGame,
	SchoolSeason,
} from "../../../common/collegeTypes.ts";
import { idb } from "../../db/index.ts";
import { getCollegeGame, getSchoolSeason } from "./read.ts";

// Notes on a school's season (its roster page) and on a college game (its box
// score), as BBGM keeps them on a pro team's season and a pro game, and the
// Notes page lists them with the pro ones.

type Info =
	| { type: "game"; gid: number }
	| { type: "teamSeason"; tid: number; season: number };

export const isCollegeNote = (info: { type: string; [key: string]: unknown }) =>
	(info.type === "game" && isCollegeGid(info.gid as number)) ||
	(info.type === "teamSeason" && isSchoolTid(info.tid as number));

const setOn = (row: { note?: string; noteBool?: 1 }, note: string) => {
	if (note === "") {
		delete row.note;
		delete row.noteBool;
	} else {
		row.note = note;
		row.noteBool = 1;
	}
};

export const setCollegeNote = async (info: Info, note: string) => {
	if (info.type === "game") {
		const game = await getCollegeGame(info.gid);
		if (!game) {
			throw new Error("Invalid object");
		}
		setOn(game, note);
		await idb.cache.collegeGames.put(game);
	} else {
		const ss = await getSchoolSeason(sidOfTid(info.tid), info.season);
		if (!ss) {
			throw new Error("Invalid object");
		}
		setOn(ss, note);
		await idb.cache.schoolSeasons.put(ss);
	}
};

// Every one with a note: the database's (by the noteBool index) with what the
// cache has that isn't flushed yet laid over it.
const withNotes = async <
	T extends { note?: string; noteBool?: 1 },
	K extends string | number,
>(
	stored: T[],
	cached: T[],
	key: (row: T) => K,
) => {
	const byKey = new Map<K, T>();
	for (const row of stored) {
		byKey.set(key(row), row);
	}
	for (const row of cached) {
		byKey.set(key(row), row);
	}
	return [...byKey.values()].filter((row) => row.noteBool === 1);
};

export const getCollegeGamesWithNotes = async (): Promise<CollegeGame[]> =>
	(
		await withNotes(
			await idb.league.getAllFromIndex("collegeGames", "noteBool"),
			await idb.cache.collegeGames.getAll(),
			(game) => game.gid,
		)
	).sort((a, b) => a.gid - b.gid);

export const getSchoolSeasonsWithNotes = async (): Promise<SchoolSeason[]> =>
	(
		await withNotes(
			await idb.league.getAllFromIndex("schoolSeasons", "noteBool"),
			await idb.cache.schoolSeasons.getAll(),
			(ss) => ss.rid,
		)
	).sort((a, b) => a.season - b.season || a.sid - b.sid);

// The Notes page's Clear all: the college ones of that kind too. Returns how
// to put them back (the undo).
export const clearCollegeNotes = async (type: "game" | "teamSeason") => {
	if (type === "game") {
		const games = await getCollegeGamesWithNotes();
		const notes = games.map((game) => [game.gid, game.note!] as const);
		for (const game of games) {
			setOn(game, "");
			await idb.cache.collegeGames.put(game);
		}
		return async () => {
			for (const [gid, note] of notes) {
				const game = await getCollegeGame(gid);
				if (game) {
					setOn(game, note);
					await idb.cache.collegeGames.put(game);
				}
			}
		};
	}
	const rows = await getSchoolSeasonsWithNotes();
	const notes = rows.map((ss) => [ss.sid, ss.season, ss.note!] as const);
	for (const ss of rows) {
		setOn(ss, "");
		await idb.cache.schoolSeasons.put(ss);
	}
	return async () => {
		for (const [sid, season, note] of notes) {
			const ss = await getSchoolSeason(sid, season);
			if (ss) {
				setOn(ss, note);
				await idb.cache.schoolSeasons.put(ss);
			}
		}
	};
};
