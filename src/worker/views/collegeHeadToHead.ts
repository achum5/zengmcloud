import { schoolTid, sidOfTid } from "../../common/college.ts";
import { schoolLogo } from "../../common/collegeLogo.ts";
import {
	COLLEGE_POSTSEASON_KINDS,
	type SchoolSeason,
} from "../../common/collegeTypes.ts";
import { g, helpers } from "../util/index.ts";
import { orderBy } from "../../common/utils.ts";
import {
	getSchools,
	getSchoolGames,
	getSchoolSeason,
	getSchoolSeasons,
	getSchoolSeasonsOf,
} from "../core/collegeLevel/read.ts";
import { SCHOOL_TOURNEY_ROUNDS } from "../util/schoolRoundsWon.ts";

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
export const seasonRecords = async (ss: SchoolSeason) => {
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
	for (const game of await getSchoolGames(sidOfTid(ss.tid), ss.season)) {
		const won = game.won.tid === schoolTid(sidOfTid(ss.tid));
		const us = won ? game.won : game.lost;
		const them = won ? game.lost : game.won;
		add(
			COLLEGE_POSTSEASON_KINDS.has(game.kind) ? post : regular,
			sidOfTid(them.tid),
			[won ? 1 : 0, won ? 0 : 1, us.pts, them.pts],
		);
	}
	return { regular, post };
};

// The other school in a national title game this school played.
const titleGameOpponent = async (ss: SchoolSeason) => {
	if (ss.playoffRoundsWon < SCHOOL_TOURNEY_ROUNDS - 1) {
		return;
	}
	const champion = ss.playoffRoundsWon >= SCHOOL_TOURNEY_ROUNDS;
	const other = (await getSchoolSeasons(ss.season)).find(
		(row) =>
			sidOfTid(row.tid) !== sidOfTid(ss.tid) &&
			(champion
				? row.playoffRoundsWon === SCHOOL_TOURNEY_ROUNDS - 1
				: row.playoffRoundsWon >= SCHOOL_TOURNEY_ROUNDS),
	);
	return other ? { sid: sidOfTid(other.tid), won: champion } : undefined;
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

// HEAD-TO-HEAD for every school, one conference at a time (365 columns
// wouldn't fit), as the pros' all-teams grid: each conference school's
// record against the others. A season: the schools in the conference that
// season; all seasons: its schools now.
export const collegeHeadToHeadAll = async ({
	cid: cidInput,
	season,
	type,
}: {
	cid: number | undefined;
	season: number | "all";
	type: SeasonType;
}) => {
	const confs = (g.get("collegeConfs") ?? []).filter((conf) => !conf.retired);
	const schools = await getSchools();
	const userSid = g.get("userSid");
	const cid =
		cidInput !== undefined && confs.some((conf) => conf.cid === cidInput)
			? cidInput
			: ((userSid !== undefined ? schools.get(userSid)?.cid : undefined) ??
				confs[0]?.cid ??
				0);

	let sids: number[];
	if (season === "all") {
		sids = [...schools.values()].filter((s) => s.cid === cid).map((s) => s.sid);
	} else {
		const seasonRows = await getSchoolSeasons(season);
		sids = seasonRows
			.filter((ss) => ss.cid === cid)
			.map((ss) => sidOfTid(ss.tid));
		if (sids.length === 0) {
			// (A season not started: the conference as it is now.)
			sids = [...schools.values()]
				.filter((s) => s.cid === cid)
				.map((s) => s.sid);
		}
	}
	const inConf = new Set(sids);

	type Info = {
		won: number;
		lost: number;
		tied: number;
		otl: number;
		winp: number;
	};
	const infoByTidByTid = new Map<number, Map<number, Info>>();
	for (const sid of sids) {
		const rows =
			season === "all"
				? await getSchoolSeasonsOf(sid)
				: [await getSchoolSeason(sid, season)].filter(
						(row): row is SchoolSeason => row !== undefined,
					);
		const byOpp = new Map<number, Info>();
		for (const ss of rows) {
			const { regular, post } = await seasonRecords(ss);
			const parts =
				type === "regularSeason"
					? [regular]
					: type === "playoffs"
						? [post]
						: [regular, post];
			for (const records of parts) {
				for (const [oppSid, [won = 0, lost = 0]] of records) {
					if (!inConf.has(oppSid)) {
						continue;
					}
					const info = byOpp.getOrInsertComputed(schoolTid(oppSid), () => ({
						won: 0,
						lost: 0,
						tied: 0,
						otl: 0,
						winp: 0,
					}));
					info.won += won;
					info.lost += lost;
				}
			}
		}
		for (const info of byOpp.values()) {
			info.winp = helpers.calcWinp(info);
		}
		infoByTidByTid.set(schoolTid(sid), byOpp);
	}

	const teams = orderBy(
		sids.map((sid) => {
			const s = schools.get(sid);
			return {
				tid: schoolTid(sid),
				abbrev: s?.abbrev ?? "???",
				name: s?.name ?? "",
				region: s?.region ?? "",
				disabled: false,
			};
		}),
		"abbrev",
	);

	return {
		college: true,
		cid,
		confs: confs.map((conf) => ({ cid: conf.cid, name: conf.name })),
		infoByTidByTid,
		season,
		teams,
		type,
	};
};
