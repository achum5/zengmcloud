import { schoolTid, sidOfTid } from "../../common/college.ts";
import { schoolLogo } from "../../common/collegeLogo.ts";
import {
	COLLEGE_POSTSEASON_KINDS,
	type SchoolSeason,
} from "../../common/collegeTypes.ts";
import { helpers } from "../util/index.ts";
import {
	getSchools,
	getSchoolGames,
	getSchoolSeason,
	getSchoolSeasons,
	getSchoolSeasonsOf,
} from "../core/collegeLevel/read.ts";
import { SCHOOL_TOURNEY_ROUNDS } from "./collegeHistory.ts";

// HEAD-TO-HEAD for a school: its record against every school it has played,
// the pro page's shape. Postseason games (conference tournaments and the
// national ones) are the "playoffs": each one a round won or lost, the
// national title game the finals. Kept on the school's season rows
// (SchoolSeason h2h); seasons from before that come from the box scores
// still kept.

type SeasonType = "regularSeason" | "playoffs" | "combined";

// [won, lost, pts, oppPts] by opponent sid.
type Records = Map<number, number[]>;

const add = (records: Records, sid: number, row: readonly number[]) => {
	const current = records.get(sid) ?? [0, 0, 0, 0];
	for (let i = 0; i < 4; i++) {
		current[i] = (current[i] ?? 0) + (row[i] ?? 0);
	}
	records.set(sid, current);
};

// One season's records, regular season and postseason.
const seasonRecords = async (ss: SchoolSeason) => {
	const regular: Records = new Map();
	const post: Records = new Map();
	if (ss.h2h && ss.h2hPost) {
		for (const [sid, row] of Object.entries(ss.h2h)) {
			add(regular, Number(sid), row);
		}
		for (const [sid, row] of Object.entries(ss.h2hPost)) {
			add(post, Number(sid), row);
		}
		return { regular, post };
	}
	for (const game of await getSchoolGames(ss.sid, ss.season)) {
		const won = game.won.sid === ss.sid;
		const us = won ? game.won : game.lost;
		const them = won ? game.lost : game.won;
		add(COLLEGE_POSTSEASON_KINDS.has(game.kind) ? post : regular, them.sid, [
			won ? 1 : 0,
			won ? 0 : 1,
			us.pts,
			them.pts,
		]);
	}
	return { regular, post };
};

// The other school in a national title game this school played.
const titleGameOpponent = async (ss: SchoolSeason) => {
	if (ss.tourneyRoundsWon < SCHOOL_TOURNEY_ROUNDS - 1) {
		return;
	}
	const champion = ss.tourneyRoundsWon >= SCHOOL_TOURNEY_ROUNDS;
	const other = (await getSchoolSeasons(ss.season)).find(
		(row) =>
			row.sid !== ss.sid &&
			(champion
				? row.tourneyRoundsWon === SCHOOL_TOURNEY_ROUNDS - 1
				: row.tourneyRoundsWon >= SCHOOL_TOURNEY_ROUNDS),
	);
	return other ? { sid: other.sid, won: champion } : undefined;
};

export const collegeHeadToHead = async ({
	season,
	tid,
	type,
}: {
	season: number | "all";
	tid: number;
	type: SeasonType;
}) => {
	const sid = sidOfTid(tid);
	const rows =
		season === "all"
			? await getSchoolSeasonsOf(sid)
			: [await getSchoolSeason(sid, season)].filter(
					(row): row is SchoolSeason => row !== undefined,
				);

	type Info = {
		won: number;
		lost: number;
		tied: number;
		otl: number;
		pts: number;
		oppPts: number;
		seriesWon: number;
		seriesLost: number;
		finalsWon: number;
		finalsLost: number;
	};
	const blank = (): Info => ({
		won: 0,
		lost: 0,
		tied: 0,
		otl: 0,
		pts: 0,
		oppPts: 0,
		seriesWon: 0,
		seriesLost: 0,
		finalsWon: 0,
		finalsLost: 0,
	});
	const bySid = new Map<number, Info>();
	const infoOf = (oppSid: number) => bySid.getOrInsertComputed(oppSid, blank);

	for (const ss of rows) {
		const { regular, post } = await seasonRecords(ss);
		const addGames = (records: Records) => {
			for (const [oppSid, [won, lost, pts, oppPts]] of records) {
				const info = infoOf(oppSid);
				info.won += won ?? 0;
				info.lost += lost ?? 0;
				info.pts += pts ?? 0;
				info.oppPts += oppPts ?? 0;
			}
		};
		if (type !== "playoffs") {
			addGames(regular);
		}
		if (type !== "regularSeason") {
			addGames(post);
			// Each postseason game is a round.
			for (const [oppSid, [won, lost]] of post) {
				const info = infoOf(oppSid);
				info.seriesWon += won ?? 0;
				info.seriesLost += lost ?? 0;
			}
			const final = await titleGameOpponent(ss);
			if (final) {
				const info = infoOf(final.sid);
				if (final.won) {
					info.finalsWon += 1;
				} else {
					info.finalsLost += 1;
				}
			}
		}
	}

	const schools = await getSchools();
	const totals = { ...blank(), winp: 0 };
	const teams = [];
	for (const [oppSid, info] of bySid) {
		if (info.won + info.lost === 0) {
			continue;
		}
		for (const key of Object.keys(info) as (keyof Info)[]) {
			totals[key] += info[key];
		}
		const s = schools.get(oppSid);
		const imgURL = s ? schoolLogo(s) : undefined;
		teams.push({
			...info,
			tid: schoolTid(oppSid),
			seasonAttrs: {
				region: s?.region ?? "",
				name: s?.name ?? "",
				abbrev: s?.abbrev ?? "???",
				imgURL,
				imgURLSmall: s?.imgURLSmall ?? imgURL,
			},
			winp: helpers.calcWinp(info),
		});
	}
	totals.winp = helpers.calcWinp(totals);

	return {
		college: true,
		season,
		teams,
		tid,
		ties: false,
		otl: false,
		totals,
		type,
	};
};
