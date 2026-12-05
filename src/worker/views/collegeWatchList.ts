import { collegeClassLabel, schoolTid } from "../../common/college.ts";
import { decodeStatsRow } from "../../common/collegeBox.ts";
import { COLLEGE_BOX_STATS } from "../../common/collegeTypes.ts";
import { PLAYER, PLAYER_STATS_TABLES } from "../../common/constants.ts";
import type { Player, PlayerStatType } from "../../common/types.ts";
import { getPlayerCollegeStats } from "../core/collegeLevel/read.ts";
import { getEWA } from "../util/advStats.basketball.ts";
import { g } from "../util/index.ts";
import { processPlayerStats } from "../util/processPlayerStats.ts";
import { collegePerOf } from "./collegeShared.ts";

// The Watch List's College season type (watch_list/<statType>/college): the
// same watched players, each with his college stat line where the pro page
// has his pro one - this season's, or his last college season's (as the pro
// page falls back on last season) - and his school, NIL deal and class where
// a pro has a team and a contract.

// A college game is 40 minutes to the pros' 48 (EWA's replacement level).
const COLLEGE_GAME_LENGTH_FACTOR = 40 / 48;

export type CollegeWatchInfo = {
	// The school he's at, or the last one he played for.
	tid?: number;
	abbrev: string;
	// NIL this season (thousands), while he's in school.
	nil?: number;
	// "Fr"..."Sr", "HS", or where he is now if he's left college.
	classLabel: string;
};

export const collegeWatchList = async <
	T extends { pid: number; stats: Record<string, unknown> },
>(
	playersAll: Player[],
	players: T[],
	stats: readonly string[],
	statType: PlayerStatType,
) => {
	const season = g.get("season");
	const schoolInfo = g.get("schoolInfoCache");
	const rawByPid = new Map(playersAll.map((p) => [p.pid, p]));
	const statsTable = PLAYER_STATS_TABLES.regular!.stats.filter((stat) =>
		stats.includes(stat),
	);

	// Each season's PER, worked out once (it needs the season's every line).
	const perBySeason = new Map<
		number,
		Awaited<ReturnType<typeof collegePerOf>>
	>();
	const perOf = async (s: number) => {
		let per = perBySeason.get(s);
		if (!per) {
			per = await collegePerOf(s);
			perBySeason.set(s, per);
		}
		return per;
	};

	const out = [];
	for (const p of players) {
		const raw = rawByPid.get(p.pid)!;
		const rows = (await getPlayerCollegeStats(p.pid)).filter(
			(row) => row.gp > 0,
		);
		// This season's line, or his last one.
		const row =
			rows.find((row) => row.season === season) ??
			rows.filter((row) => row.season < season).at(-1);

		const inSchool =
			raw.tid === PLAYER.COLLEGE &&
			raw.school !== undefined &&
			raw.school.year0 <= season;
		const sid = inSchool ? raw.school!.sid : (row?.sid ?? raw.school?.sid);
		const school = sid === undefined ? undefined : schoolInfo[sid];

		let classLabel;
		if (inSchool) {
			classLabel = collegeClassLabel(
				{ collegeYear0: raw.school!.year0 },
				season,
			);
		} else if (raw.tid === PLAYER.COLLEGE) {
			// A high school senior, signed or still being recruited.
			classLabel = "HS";
		} else if (raw.tid === PLAYER.RETIRED) {
			classLabel = "Left";
		} else if (raw.tid === PLAYER.UNDRAFTED) {
			classLabel = raw.school?.exit === undefined ? "HS" : "Draft";
		} else {
			classLabel = "Pro";
		}

		const college: CollegeWatchInfo = {
			tid: sid === undefined ? undefined : schoolTid(sid),
			abbrev: school?.abbrev ?? "",
			nil: inSchool ? raw.school!.nil : undefined,
			classLabel,
		};

		let statsOut: Record<string, unknown> = {};
		if (row) {
			const line = decodeStatsRow(row);
			const totals: Record<string, number> = { gp: line.gp, ba: 0 };
			for (const key of COLLEGE_BOX_STATS) {
				totals[key] = line[key];
			}
			const per = (await perOf(row.season))(line);
			statsOut = {
				...processPlayerStats(totals as any, statsTable, statType),
				gp: line.gp,
				per,
				ewa: getEWA(
					per,
					line.min,
					raw.ratings.at(-1)?.pos ?? "",
					COLLEGE_GAME_LENGTH_FACTOR,
				),
				season: row.season,
			};
		}
		for (const stat of stats) {
			statsOut[stat] ??= undefined;
		}

		out.push({ ...p, stats: statsOut, college });
	}
	return out;
};
