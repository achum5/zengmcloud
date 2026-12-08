import { confsByName } from "../../common/confs.ts";
import { shownSchoolSid } from "../core/collegeLevel/shownSchool.ts";
import { getLiveShown } from "../util/liveGameShown.ts";
import { g, helpers } from "../util/index.ts";
import { defineView } from "../util/defineView.ts";
import { headToHead } from "../core/index.ts";
import { PHASE } from "../../common/constants.ts";
import { orderBy } from "../../common/utils.ts";
import type { RouteParams } from "../../ui/router/types.ts";
import { validateSeason } from "../util/processInputs.ts";
import { validateSeasonType } from "../util/processInputs.ts";
import { schoolTid, sidOfTid } from "../../common/college.ts";
import { getSchools, getSchoolSeasons } from "../core/collegeLevel/read.ts";

export const processInputs = (params: RouteParams<"headToHeadAll">) => {
	let season: number | "all";

	if (params.season && params.season !== "all") {
		season = validateSeason(params.season);
	} else {
		season = "all";
	}

	// The college level: head2head_all/<season>/<type>/college[/<cid>], one
	// conference's schools (365 columns wouldn't fit).
	const college = params.level === "college" && !!g.get("collegeLevel");
	return {
		season,
		type: validateSeasonType(params.type, "combined"),
		college,
		cid:
			college && params.cid !== undefined && /^\d+$/.test(params.cid)
				? Number.parseInt(params.cid)
				: undefined,
	};
};

// A conference's schools: that season's, or (all seasons, or a season not
// started) as it is now. The coach's conference if none is picked.
const confSchools = async (
	cidInput: number | undefined,
	season: number | "all",
) => {
	const confs = (g.get("collegeConfs") ?? []).filter((conf) => !conf.retired);
	const schools = await getSchools();
	const userSid = shownSchoolSid();
	const cid =
		cidInput !== undefined && confs.some((conf) => conf.cid === cidInput)
			? cidInput
			: ((userSid !== undefined ? schools.get(userSid)?.cid : undefined) ??
				confs[0]?.cid ??
				0);
	const now = [...schools.values()]
		.filter((s) => s.cid === cid)
		.map((s) => s.sid);
	let sids = now;
	if (season !== "all") {
		const seasonSids = (await getSchoolSeasons(season))
			.filter((ss) => ss.cid === cid)
			.map((ss) => sidOfTid(ss.tid));
		if (seasonSids.length > 0) {
			sids = seasonSids;
		}
	}
	return {
		cid,
		confs: confsByName(confs).map((conf) => ({
			cid: conf.cid,
			name: conf.name,
		})),
		teams: sids.map((sid) => {
			const s = schools.get(sid);
			return {
				tid: schoolTid(sid),
				abbrev: s?.abbrev ?? "???",
				name: s?.name ?? "",
				region: s?.region ?? "",
				disabled: false,
			};
		}),
	};
};

export default defineView({
	id: "headToHeadAll",
	processInputs,
	load: async ({
		inputs: { season, type, college, cid },
		updateEvents,
		prevInputs,
	}) => {
		if (
			((season === g.get("season") || season === "all") &&
				updateEvents.has("gameSim")) ||
			season !== prevInputs?.season ||
			type !== prevInputs?.type ||
			college !== prevInputs?.college ||
			cid !== prevInputs?.cid
		) {
			// The college level: one conference's schools.
			const conf = college ? await confSchools(cid, season) : undefined;
			const simpleSums = ["won", "lost", "tied", "otl"] as const;
			type TeamInfo = Record<(typeof simpleSums)[number], number> & {
				winp: number;
			};

			const infoByTidByTid = new Map<number, Map<number, TeamInfo>>();
			const gpByTid = new Map<number, number>();

			await headToHead.iterate(
				{
					tid: "all",
					type,
					season,
					// (A game still being played live on somebody's screen isn't
					// in these yet.)
					liveShown: await getLiveShown(),
					tids: conf?.teams.map((t) => t.tid),
				},
				(info) => {
					let infoByTid = infoByTidByTid.get(info.tid2);
					if (!infoByTid) {
						infoByTid = new Map();
						infoByTidByTid.set(info.tid2, infoByTid);
					}
					const current = infoByTid.get(info.tid);
					if (current) {
						for (const key of simpleSums) {
							current[key] += info[key];
						}
					} else {
						infoByTid.set(info.tid, {
							...info,
							winp: 0,
						});
					}

					const gp = info.won + info.lost + info.otl + info.tied;
					gpByTid.set(info.tid, (gpByTid.get(info.tid) ?? 0) + gp);
				},
			);

			let teams = orderBy(
				conf?.teams ??
					g.get("teamInfoCache").map((t, tid) => ({
						tid,
						abbrev: t.abbrev,
						name: t.name,
						region: t.region,
						disabled: t.disabled,
					})),
				"abbrev",
			);

			if (season !== "all" && !conf) {
				const currentSeason = g.get("season");
				if (
					season < currentSeason ||
					(season === currentSeason && g.get("phase") > PHASE.REGULAR_SEASON)
				) {
					// For old seasons, don't include teams that played no games (inactive or didn't exist yet)
					teams = teams.filter((t) => {
						const gp = gpByTid.get(t.tid) ?? 0;
						return gp > 0;
					});
				} else if (season === currentSeason) {
					// For current season, don't include inactive teams
					teams = teams.filter((t) => !t.disabled);
				}
			}

			for (const infoByTid of infoByTidByTid.values()) {
				for (const info of infoByTid.values()) {
					info.winp = helpers.calcWinp(info);
				}
			}

			return {
				college,
				cid: conf?.cid,
				confs: conf?.confs,
				infoByTidByTid,
				season,
				teams,
				type,
			};
		}
	},
});
