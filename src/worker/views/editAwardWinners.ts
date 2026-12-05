import { PLAYER } from "../../common/constants.ts";
import type { Award } from "../../common/types.ts";
import { defineView } from "../util/defineView.ts";
import { omit, orderBy } from "../../common/utils.ts";
import { idb } from "../db/index.ts";
import { g } from "../util/index.ts";
import { getPlayers } from "../core/awards/getPlayers.ts";
import { getSeasonState, validateSeasonOnly } from "../util/processInputs.ts";
import { isCurrentSeasonComplete } from "../../common/seasons.ts";
import { team } from "../core/index.ts";
import type { RouteParams } from "../../ui/router/types.ts";
import { schoolTid } from "../../common/college.ts";
import { getCollegeSeasonLines } from "../core/collegeLevel/read.ts";
import { collegePerOfRows } from "./collegeShared.ts";

const processInputs = (params: RouteParams<"editAwardWinners">) => ({
	...validateSeasonOnly(params),
	// The college level's awards: its rows of the awards store, saved by
	// collegeLevel/awards.ts updateCollegeAwards.
	college: params.type === "college" && !!g.get("collegeLevel"),
});

// The college level's players to pick from: everyone who played in college
// that season, his per game line (the one with the most games, for a
// mid-season transfer) where the pro page reads a pro's currentStats.
const collegePlayers = async (season: number) => {
	const rows = (await getCollegeSeasonLines(season)).filter(
		(row) => row.gp > 0,
	);
	const perOf = collegePerOfRows(rows);
	const byPid = new Map<
		number,
		{ tid: number; stats: Record<string, number> }
	>();
	for (const s of rows) {
		const gp = Math.max(1, s.gp);
		const prev = byPid.get(s.pid);
		if (prev && prev.stats.gp! >= s.gp) {
			continue;
		}
		byPid.set(s.pid, {
			tid: schoolTid(s.sid),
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
	return orderBy(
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
					lastTid: line.tid,
					currentStats: {
						regularSeason: { ...line.stats, tid: line.tid },
					} as Record<string, Record<string, any> | undefined>,
				},
			];
		}),
		["ovr", "lastName", "firstName"],
		["desc", "asc", "asc"],
	);
};

// Indexed by cid, as the page reads them.
const collegeConfs = () => {
	const confs: { cid: number; name: string }[] = [];
	for (const conf of g.get("collegeConfs") ?? []) {
		confs[conf.cid] = { cid: conf.cid, name: conf.name };
	}
	return confs;
};

const proPlayers = async (season: number, awards: Award[]) => {
	const statRanges = new Set(
		awards.map((award) => award.statRange ?? "regularSeason"),
	);

	// const { statOverridesByMatchup } = persistedAwardsToAwardSetting(awards);

	const { players: playersRaw } = await getPlayers(
		season,
		statRanges,
		undefined, // statOverridesByMatchup,
		undefined,
	);

	// stats not needed, since we're only showing currentStats
	return orderBy(
		playersRaw.map((p) => {
			const lastTid =
				p.stats.findLast((row) => row.season === season)?.tid ??
				PLAYER.DOES_NOT_EXIST;
			return {
				...omit(p, ["stats"]),
				lastTid,
			};
		}),
		[
			(p) => p.ratings.findLast((row) => row.season === season)?.ovr ?? 0,
			"lastName",
			"firstName",
		],
		["desc", "asc", "asc"],
	);
};

export default defineView({
	id: "editAwardWinners",
	processInputs,
	load: async ({ inputs, updateEvents, prevInputs }) => {
		if (
			updateEvents.has("firstRun") ||
			prevInputs?.season !== inputs.season ||
			prevInputs.college !== inputs.college
		) {
			if (!g.get("godMode")) {
				// https://stackoverflow.com/a/59923262/786644
				const returnValue = {
					errorMessage:
						"You can't edit award winners unless you enable God Mode.",
				};
				return returnValue;
			}

			const { college } = inputs;
			const getAwards = (season: number) =>
				college
					? idb.merged.awards.getCollege(season)
					: idb.merged.awards.get(season);

			let season = inputs.season;
			let awards = await getAwards(season);
			if (!awards) {
				// (The college level's come when its regular season ends.)
				if (
					g.get("season") === season &&
					(college || !isCurrentSeasonComplete(getSeasonState()))
				) {
					season -= 1;
					awards = await getAwards(season);
				}
			}

			if (!awards) {
				// https://stackoverflow.com/a/59923262/786644
				const returnValue = {
					errorMessage: "No awards found for this season.",
				};
				return returnValue;
			}

			// (A college player's line is in the regularSeason slot the page
			// reads, with the stats college awards show.)
			const players = college
				? ((await collegePlayers(season)) as unknown as Awaited<
						ReturnType<typeof proPlayers>
					>)
				: await proPlayers(season, awards.awards);

			const actualAwards = awards.awards;

			const teams = await team.getFormattedAll({
				attrs: ["tid"],
				seasonAttrs: ["abbrev"],
				season,
				college,
			});
			const abbrevsByTid: Record<number, string> = {};
			for (const t of teams) {
				abbrevsByTid[t.tid] = t.seasonAttrs.abbrev;
			}

			return {
				abbrevsByTid,
				awards: actualAwards,
				confs: college ? collegeConfs() : g.get("confs", season),
				divs: college ? [] : g.get("divs", season),
				players,
				season,
				college,
			};
		}
	},
});
