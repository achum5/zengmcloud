import { schoolTid, sidOfTid } from "../../common/college.ts";
import { decodeStatsRow } from "../../common/collegeBox.ts";
import type {
	Award,
	AwardInfoIndividual,
	AwardPlayer,
} from "../../common/types.ts";
import {
	collegeAwardCandidates,
	makeCollegeAwards,
	NATIONAL_AWARDS,
} from "../core/collegeLevel/awards.ts";
import { getSchools, getSchoolSeasons } from "../core/collegeLevel/read.ts";
import { player } from "../core/index.ts";
import { idb } from "../db/index.ts";
import { g } from "../util/index.ts";
import addFirstNameShort from "../util/addFirstNameShort.ts";
import { collegePerOf } from "./collegeShared.ts";

// AWARD RACES for the college level: the pro page, fed the college season's
// awards (collegeLevel/awards.ts). This season's races come from the stat
// lines as they stand until the awards are given; after that, and for past
// seasons, the voting as it was (each award keeps its top five).

// College stat lines have no win shares, so All-Defensive and the defensive
// player of the year show the box score's defense.
const STATS = {
	offense: ["pts", "trb", "ast", "per", "score"],
	defense: ["trb", "blk", "stl", "score"],
};

const awardsFor = async (season: number) => {
	const stored =
		(await idb.cache.collegeAwards.get(season)) ??
		(await idb.league.get("collegeAwards", season));
	const given = stored?.awards.filter(
		(award) => award.shortName !== NATIONAL_AWARDS.mop.shortName,
	);
	if (given && given.length > 0) {
		return given;
	}
	if (season !== g.get("season")) {
		return [];
	}
	const schoolSeasons = await getSchoolSeasons(season);
	const candidates = await collegeAwardCandidates(season, schoolSeasons);
	return makeCollegeAwards(season, candidates, schoolSeasons).awards;
};

// Last season's per-game line, for Most Improved's changes.
const prevSeasonLines = async (season: number, pids: number[]) => {
	const out = new Map<number, Record<string, number>>();
	const perOf = await collegePerOf(season - 1);
	for (const pid of pids) {
		const row =
			(await idb.cache.collegeStats.get(`${season - 1}-${pid}`)) ??
			(await idb.league.get("collegeStats", `${season - 1}-${pid}`));
		if (!row) {
			continue;
		}
		const s = decodeStatsRow(row);
		const gp = Math.max(1, s.gp);
		out.set(pid, {
			pts: s.pts / gp,
			trb: (s.orb + s.drb) / gp,
			ast: s.ast / gp,
			blk: s.blk / gp,
			stl: s.stl / gp,
			per: perOf(s),
		});
	}
	return out;
};

export const collegeAwardRaces = async (season: number) => {
	const awards = await awardsFor(season);
	const schools = await getSchools();

	const pids = new Set<number>();
	for (const award of awards) {
		const winners =
			award.numTeams === undefined ? award.winner : award.winner.flat();
		for (const p of winners) {
			if (p.pid !== undefined) {
				pids.add(p.pid);
			}
		}
	}
	const playersRaw = await idb.merged.players.getAll({ pids: [...pids] });
	const formatted = await player.formatAll(playersRaw, {
		attrs: [
			"pid",
			"tid",
			"firstName",
			"lastName",
			"age",
			"injury",
			"watch",
			"hof",
			"draft",
		],
		ratings: ["ovr", "dovr", "pos", "skills"],
		season,
		showNoStats: true,
		showRookies: true,
		fuzz: true,
	});
	const byPid = new Map(formatted.map((p) => [p.pid as number, p]));
	const isMip = (award: Award) =>
		award.shortName === NATIONAL_AWARDS.mip.shortName;
	const prevLines = await prevSeasonLines(
		season,
		awards
			.filter(isMip)
			.flatMap((award) =>
				(award as AwardInfoIndividual).winner
					.map((p) => p.pid)
					.filter((pid): pid is number => pid !== undefined),
			),
	);

	const augment = (
		award: Award,
		winners: (Partial<AwardPlayer> & Pick<AwardPlayer, "statOverrides">)[],
	) =>
		addFirstNameShort(
			winners.flatMap((winner) => {
				const p = winner.pid === undefined ? undefined : byPid.get(winner.pid);
				if (!p || winner.tid === undefined) {
					return [];
				}
				const stats = (winner.statOverrides ?? {}) as Record<string, number>;
				const prev = prevLines.get(p.pid as number);
				return [
					{
						...p,
						pid: p.pid as number,
						pos: p.ratings.pos as string,
						ratings: [{ ...p.ratings, season }],
						// Last season's line, for Most Improved.
						stats:
							isMip(award) && prev
								? [{ ...prev, season: season - 1, playoffs: false }]
								: [],
						currentStats: {
							...stats,
							score: stats.score,
							tid: winner.tid,
							abbrev: schools.get(sidOfTid(winner.tid))?.abbrev ?? "???",
							jerseyNumber: undefined,
						},
						// Shown from currentStats, as the pro page shows stats with
						// no override.
						statOverrides: undefined,
						opoyOverride: undefined,
						scoreBreakdown: undefined,
						odds: undefined,
					},
				];
			}),
		);

	// (A team award is a race for each team, as on the pro page.)
	const awardCandidates: object[] = [];
	for (const award of awards) {
		const stats = STATS[award.showStats === "defense" ? "defense" : "offense"];
		if (award.numTeams === undefined) {
			awardCandidates.push({
				...award,
				numTeams: undefined,
				rank: undefined,
				players: augment(award, award.winner),
				stats,
			});
			continue;
		}
		for (const [i, winner] of award.winner.entries()) {
			awardCandidates.push({
				...award,
				rank: i + 1,
				players: augment(award, winner),
				stats,
			});
		}
	}

	// Records, by school tid.
	const teams: Record<
		number,
		{
			tid: number;
			seasonAttrs: { won: number; lost: number; tied: number; otl: number };
		}
	> = {};
	for (const ss of await getSchoolSeasons(season)) {
		const tid = schoolTid(ss.sid);
		teams[tid] = {
			tid,
			seasonAttrs: { won: ss.won, lost: ss.lost, tied: 0, otl: 0 },
		};
	}

	// Indexed by cid, as the page reads them.
	const confs: { cid: number; name: string }[] = [];
	for (const conf of g.get("collegeConfs") ?? []) {
		confs[conf.cid] = { cid: conf.cid, name: conf.name };
	}

	return {
		awardCandidates,
		college: true,
		confs,
		divs: [],
		season,
		teams,
	};
};
