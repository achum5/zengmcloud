import { schoolTid } from "../../common/college.ts";
import { decodeStatsRow } from "../../common/collegeBox.ts";
import { PLAYER } from "../../common/constants.ts";
import { orderBy } from "../../common/utils.ts";
import { getSchools } from "../core/collegeLevel/read.ts";
import { idb } from "../db/index.ts";
import { g } from "../util/index.ts";
import { collegePerOfRows } from "./collegeShared.ts";
import { seasonStatRows } from "./collegeStats.ts";

// EDIT AWARD WINNERS for the college level (God Mode): the pro page, fed a
// season's college awards (collegeAwards) and everyone who played in college
// that season to pick from, his stat line in the shape the pro page reads.
// Saved by collegeLevel/awards.ts updateCollegeAwards.

export const collegeEditAwardWinners = async (inputSeason: number) => {
	let season = inputSeason;
	let awards =
		(await idb.cache.collegeAwards.get(season)) ??
		(await idb.league.get("collegeAwards", season));
	if (!awards && season === g.get("season")) {
		// (This season's come when its regular season ends.)
		season -= 1;
		awards = await idb.merged.collegeAwards.get(season);
	}
	if (!awards) {
		return {
			errorMessage: "No awards found for this season.",
		};
	}

	const schools = await getSchools();
	const rows = (await seasonStatRows(season)).filter((row) => row.gp > 0);
	const perOf = collegePerOfRows(rows);
	const byPid = new Map<
		number,
		{ tid: number; stats: Record<string, number> }
	>();
	for (const row of rows) {
		const s = decodeStatsRow(row);
		const gp = Math.max(1, s.gp);
		// (A transfer mid-season: his line with the most games.)
		const prev = byPid.get(row.pid);
		if (prev && prev.stats.gp! >= s.gp) {
			continue;
		}
		byPid.set(row.pid, {
			tid: schoolTid(row.sid),
			stats: {
				gp: s.gp,
				pts: s.pts / gp,
				trb: (s.orb + s.drb) / gp,
				ast: s.ast / gp,
				blk: s.blk / gp,
				stl: s.stl / gp,
				per: perOf(s),
			},
		});
	}

	const playersRaw = await idb.merged.players.getAll({
		pids: [...byPid.keys()],
	});
	const players = orderBy(
		playersRaw.flatMap((p) => {
			const line = byPid.get(p.pid);
			if (!line) {
				return [];
			}
			const ratings = p.ratings.findLast((row) => row.season === season);
			return [
				{
					pid: p.pid,
					name: `${p.firstName} ${p.lastName}`,
					firstName: p.firstName,
					lastName: p.lastName,
					pos: ratings?.pos ?? p.ratings.at(-1)?.pos ?? "",
					ovr: ratings?.ovr ?? 0,
					lastTid: line.tid ?? PLAYER.DOES_NOT_EXIST,
					currentStats: {
						regularSeason: { ...line.stats, tid: line.tid },
					} as Record<string, Record<string, any> | undefined>,
				},
			];
		}),
		["ovr", "lastName", "firstName"],
		["desc", "asc", "asc"],
	);

	const abbrevsByTid: Record<number, string> = {};
	for (const s of schools.values()) {
		abbrevsByTid[schoolTid(s.sid)] = s.abbrev;
	}
	// Indexed by cid, as the page reads them.
	const confs: { cid: number; name: string }[] = [];
	for (const conf of g.get("collegeConfs") ?? []) {
		confs[conf.cid] = { cid: conf.cid, name: conf.name };
	}

	return {
		abbrevsByTid,
		awards: awards.awards,
		college: true,
		confs,
		divs: [],
		players,
		season,
	};
};
