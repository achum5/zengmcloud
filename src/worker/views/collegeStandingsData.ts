import { sidOfTid } from "../../common/college.ts";
import { schoolLogo } from "../../common/collegeLogo.ts";
import { g, helpers } from "../util/index.ts";
import {
	getSchools,
	getSchoolSeasons,
	getSchoolTeamStats,
	sumSchoolStats,
} from "../core/collegeLevel/read.ts";
import { orderConference } from "./collegeShared.ts";

// The college level on the pro standings page (type "college"): each
// conference a group, ordered by conference record, in the shape the page
// takes for teams.

const streakText = (streak: number) =>
	streak === 0 ? "" : streak > 0 ? `Won ${streak}` : `Lost ${-streak}`;

export const collegeStandings = async (season: number) => {
	const schools = await getSchools();
	const schoolSeasons = await getSchoolSeasons(season);
	const teamStats = await getSchoolTeamStats(season);
	// A conference deleted since shows only in the seasons it was played.
	const confs = (g.get("collegeConfs") ?? []).filter(
		(conf) => !conf.retired || schoolSeasons.some((ss) => ss.cid === conf.cid),
	);

	const ranks = new Map<number, number>();
	const polls = g.get("schoolPolls");
	if (polls?.season === season && polls.weeks.length > 0) {
		for (const [i, sid] of polls.weeks.at(-1)!.sids.entries()) {
			ranks.set(sid, i + 1);
		}
	} else {
		for (const ss of schoolSeasons) {
			if (ss.rank !== undefined) {
				ranks.set(sidOfTid(ss.tid), ss.rank);
			}
		}
	}

	const regionOf = (sid: number) => schools.get(sid)?.region ?? "";

	const groups = confs.map((conf) => {
		const ordered = orderConference(
			schoolSeasons.filter((ss) => ss.cid === conf.cid),
			regionOf,
		);
		return ordered.map(({ row: ss, gb }, i) => {
			const sid = sidOfTid(ss.tid);
			const s = schools.get(sid);
			const stats = sumSchoolStats(teamStats.get(sid));
			const gp = stats.gp!;
			return {
				tid: ss.tid,
				seasonAttrs: {
					cid: conf.cid,
					did: conf.cid,
					won: ss.won,
					lost: ss.lost,
					tied: 0,
					otl: 0,
					winp: helpers.calcWinp({ won: ss.won, lost: ss.lost } as any),
					pts: 0,
					ptsPct: 0,
					wonHome: ss.wonHome,
					lostHome: ss.lostHome,
					tiedHome: 0,
					otlHome: 0,
					wonAway: ss.wonAway,
					lostAway: ss.lostAway,
					tiedAway: 0,
					otlAway: 0,
					wonConf: ss.wonConf,
					lostConf: ss.lostConf,
					tiedConf: 0,
					otlConf: 0,
					wonDiv: 0,
					lostDiv: 0,
					tiedDiv: 0,
					otlDiv: 0,
					lastTen: "",
					streak: streakText(ss.streak),
					abbrev: s?.abbrev ?? "",
					region: s?.region ?? "",
					name: s?.name ?? "",
					clinchedPlayoffs: undefined,
					imgURL: s ? schoolLogo(s) : undefined,
					imgURLSmall: s?.imgURLSmall,
				},
				stats: {
					gp,
					pts: gp > 0 ? stats.pts! / gp : 0,
					oppPts: gp > 0 ? stats.oppPts! / gp : 0,
				},
				ats: "",
				over500: "",
				sos: undefined,
				gb: { league: 0, conf: gb, div: gb },
				// The rank column shows the Top 25 rank.
				rank: {
					playoffs: ranks.get(sid) ?? 0,
					league: 0,
					conf: i + 1,
					div: i + 1,
				},
				tiebreaker: undefined,
			};
		});
	});

	return {
		confs: confs.map((conf) => ({
			cid: conf.cid,
			name: conf.name,
			abbrev: conf.abbrev,
			imgURL: conf.imgURL,
		})),
		divs: confs.map((conf) => ({
			did: conf.cid,
			cid: conf.cid,
			name: conf.name,
		})),
		maxPlayoffSeed: 0,
		maxPlayoffSeedNoPlayIn: 0,
		numPlayoffByes: 0,
		playIn: false,
		playoffsByConf: false as const,
		pointsFormula: "",
		rankingGroups: {
			league: [groups.flat()],
			conf: groups,
			div: groups,
		},
		season,
		showTiebreakers: false,
		ties: false,
		otl: false,
		tiebreakers: [],
		type: "college" as const,
		usePts: false,
	};
};
