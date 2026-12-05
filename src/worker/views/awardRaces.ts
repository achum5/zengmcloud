import { getLiveShown } from "../util/liveGameShown.ts";
import { g } from "../util/index.ts";
import { getAwardCandidates } from "../core/awards/getAwardCandidates.ts";
import { groupByUnique } from "../../common/utils.ts";
import getAwardRaceOdds, { raceKey } from "../core/season/getAwardRaceOdds.ts";
import { defineView } from "../util/defineView.ts";
import { validateSeasonOnly } from "../util/processInputs.ts";
import { team } from "../core/index.ts";
import type { RouteParams } from "../../ui/router/types.ts";
import { sidOfTid } from "../../common/college.ts";
import type {
	Award,
	AwardInfoIndividual,
	AwardPlayer,
} from "../../common/types.ts";
import {
	collegeAwardCandidates as collegeVoting,
	makeCollegeAwards,
	NATIONAL_AWARDS,
} from "../core/collegeLevel/awards.ts";
import {
	getCollegeLine,
	getSchools,
	getSchoolSeasons,
} from "../core/collegeLevel/read.ts";
import { player } from "../core/index.ts";
import { idb } from "../db/index.ts";
import addFirstNameShort from "../util/addFirstNameShort.ts";
import { collegePerOf } from "./collegeShared.ts";

const processInputs = (params: RouteParams<"awardRaces">) => ({
	...validateSeasonOnly(params),
	// The college level: the college season's awards
	// (collegeLevel/awards.ts), on the schools.
	college: params.type === "college" && !!g.get("collegeLevel"),
});

// College stat lines have no win shares, so All-Defensive and the defensive
// player of the year show the box score's defense.
const STATS = {
	offense: ["pts", "trb", "ast", "per", "score"],
	defense: ["trb", "blk", "stl", "score"],
};

const collegeAwardsFor = async (season: number) => {
	const stored = await idb.merged.awards.getCollege(season);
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
	const candidates = await collegeVoting(season, schoolSeasons);
	return makeCollegeAwards(season, candidates, schoolSeasons).awards;
};

// Last season's per-game line, for Most Improved's changes.
const prevSeasonLines = async (season: number, pids: number[]) => {
	const out = new Map<number, Record<string, number>>();
	const perOf = await collegePerOf(season - 1);
	for (const pid of pids) {
		const row = await getCollegeLine(pid, season - 1);
		if (!row) {
			continue;
		}
		const s = row;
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

// The college level's races, in the shape getAwardCandidates gives the pro
// page: this season's from the stat lines as they stand until the awards are
// given; after that, and for past seasons, the voting as it was (each award
// keeps its top five).
const collegeAwardCandidates = async (season: number) => {
	const awards = await collegeAwardsFor(season);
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
	return awardCandidates;
};

// Indexed by cid, as the page reads them.
const collegeConfs = () => {
	const confs: { cid: number; name: string }[] = [];
	for (const conf of g.get("collegeConfs") ?? []) {
		confs[conf.cid] = { cid: conf.cid, name: conf.name };
	}
	return confs;
};

export default defineView({
	id: "awardRaces",
	processInputs,
	load: async ({ inputs, updateEvents, prevInputs }) => {
		if (
			updateEvents.has("firstRun") ||
			(inputs.season === g.get("season") &&
				(updateEvents.has("gameSim") || updateEvents.has("playerMovement"))) ||
			inputs.season !== prevInputs?.season ||
			inputs.college !== prevInputs.college
		) {
			const { college } = inputs;
			// (A game still being played live on somebody's screen isn't in the
			// numbers yet.)
			const liveShown = await getLiveShown();
			const awardCandidates = college
				? ((await collegeAwardCandidates(inputs.season)) as never as Awaited<
						ReturnType<typeof getAwardCandidates>
					>["awardCandidates"][number])
				: (
						await getAwardCandidates(inputs.season, undefined, {
							breakdown: true,
							liveShown,
						})
					).awardCandidates.flat();

			// Live odds come from the shared award-race model (getAwardRaceOdds), the
			// exact same source the Sportsbook prices its award futures from, so the
			// two pages always agree. Past seasons have no race to price.
			if (!college && inputs.season === g.get("season")) {
				try {
					const odds = new Map<string, Map<number, number>>();
					for (const race of await getAwardRaceOdds(inputs.season)) {
						odds.set(
							raceKey(race),
							new Map(race.players.map((p) => [p.pid, p.odds])),
						);
					}
					for (const award of awardCandidates) {
						if (award.numTeams !== undefined) {
							continue;
						}
						const byPid = odds.get(raceKey(award));
						for (const p of award.players) {
							p.odds = byPid?.get(p.pid);
						}
					}
				} catch (error) {
					console.error("Award race odds unavailable", error);
				}
			}

			const teams = await team.getFormattedAll({
				liveShown,
				attrs: ["tid"],
				seasonAttrs: ["won", "lost", "tied", "otl"],
				season: inputs.season,
				college,
			});

			return {
				awardCandidates,
				confs: college ? collegeConfs() : g.get("confs", inputs.season),
				divs: college ? [] : g.get("divs", inputs.season),
				season: inputs.season,
				teams: groupByUnique(teams, "tid"),
				college,
			};
		}
	},
});
