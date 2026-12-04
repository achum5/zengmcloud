import { collegeClassLabel, collegeDayDate } from "../../common/college.ts";
import { decodeStatsRow } from "../../common/collegeBox.ts";
import { PLAYER } from "../../common/constants.ts";
import type { RouteParams } from "../../ui/router/types.ts";
import { idb } from "../db/index.ts";
import { g } from "../util/index.ts";
import { player } from "../core/index.ts";
import { defineView } from "../util/defineView.ts";
import { validateSeason } from "../util/processInputs.ts";
import {
	getSchoolGames,
	getSchoolSeason,
	getSchoolSeasonsOf,
	getSchoolStats,
} from "../core/collegeLevel/read.ts";
import { schoolPageData } from "./collegeShared.ts";

// A school's page: its record, roster with stat lines, and schedule.

const processInputs = (params: RouteParams<"school">) => {
	// "ABBREV_sid", like a pro team's "ATL_0", or just the sid.
	const sid = Number.parseInt(
		String(params.sid ?? "")
			.split("_")
			.at(-1)!,
	);
	return {
		sid: Number.isNaN(sid) ? undefined : sid,
		season: validateSeason(params.season),
	};
};

export default defineView({
	id: "school",
	processInputs,
	load: async ({ inputs: { sid, season }, updateEvents, prevInputs }) => {
		if (
			!updateEvents.has("firstRun") &&
			!updateEvents.has("gameSim") &&
			!updateEvents.has("newPhase") &&
			!updateEvents.has("playerMovement") &&
			sid === prevInputs?.sid &&
			season === prevInputs?.season
		) {
			return;
		}

		const { schools, confs, ranks } = await schoolPageData(season);
		const school = sid !== undefined ? schools.get(sid) : undefined;
		if (!school) {
			return {
				school: undefined,
				schoolOptions: [],
			};
		}

		const ss = await getSchoolSeason(school.sid, season);
		const seasons = (await getSchoolSeasonsOf(school.sid)).map(
			(row) => row.season,
		);

		// The roster: everyone there now, or everyone who played for it in a
		// past season.
		const statsByPid = new Map(
			(await getSchoolStats(school.sid, season)).map((row) => [
				row.pid,
				decodeStatsRow(row),
			]),
		);
		const players =
			season === g.get("season")
				? (
						await idb.cache.players.indexGetAll("playersByTid", PLAYER.COLLEGE)
					).filter((p) => p.school?.sid === school.sid)
				: (
						await Promise.all(
							[...statsByPid.keys()].map((pid) => idb.merged.players.get(pid)),
						)
					).filter((p) => p !== undefined);

		const roster = players.map((p) => {
			const r =
				p.ratings.findLast((row) => row.season <= season) ?? p.ratings[0]!;
			const s = statsByPid.get(p.pid);
			const gp = s?.gp ?? 0;
			const per = (x: number) => (gp > 0 ? x / gp : 0);
			const pct = (made: number, att: number) =>
				att > 0 ? (100 * made) / att : 0;
			return {
				pid: p.pid,
				firstName: p.firstName,
				lastName: p.lastName,
				pos: r.pos,
				classLabel: p.school
					? collegeClassLabel({ collegeYear0: p.school.year0 }, season)
					: "",
				stars: p.school?.stars,
				age: season - p.born.year,
				hgt: p.hgt,
				// Fuzzed, as on his page and every pro roster.
				ovr: player.fuzzRating(r.ovr, r.fuzz),
				pot: player.fuzzRating(r.pot, r.fuzz),
				skills: r.skills,
				injury: season === g.get("season") ? p.injury : undefined,
				value: p.value,
				stats: {
					gp,
					min: per(s?.min ?? 0),
					pts: per(s?.pts ?? 0),
					trb: per((s?.orb ?? 0) + (s?.drb ?? 0)),
					ast: per(s?.ast ?? 0),
					stl: per(s?.stl ?? 0),
					blk: per(s?.blk ?? 0),
					fgp: pct(s?.fg ?? 0, s?.fga ?? 0),
					tpp: pct(s?.tp ?? 0, s?.tpa ?? 0),
					ftp: pct(s?.ft ?? 0, s?.fta ?? 0),
				},
			};
		});
		roster.sort((a, b) => b.value - a.value);

		// The schedule: games played (box scores kept a few seasons), then the
		// ones still to come this season.
		const games = [];
		for (const game of await getSchoolGames(school.sid, season)) {
			const homeIndex = game.teams[0].sid === school.sid ? 0 : 1;
			const us = game.teams[homeIndex];
			const them = game.teams[1 - homeIndex]!;
			games.push({
				gid: game.gid as number | undefined,
				date: collegeDayDate(season, game.day),
				oppSid: them.sid,
				home: homeIndex === 0,
				neutralSite: !!game.neutralSite,
				conf: game.kind === "conf",
				result: {
					won: us.pts > them.pts,
					pts: us.pts,
					oppPts: them.pts,
					overtimes: game.overtimes,
				} as
					| {
							won: boolean;
							pts: number;
							oppPts: number;
							overtimes: number;
					  }
					| undefined,
			});
		}
		if (season === g.get("season")) {
			const upcoming = (await idb.cache.collegeSchedule.getAll())
				.filter(
					(game) => game.homeSid === school.sid || game.awaySid === school.sid,
				)
				.sort((a, b) => a.day - b.day || a.gid - b.gid);
			for (const game of upcoming) {
				const home = game.homeSid === school.sid;
				games.push({
					gid: undefined,
					date: collegeDayDate(season, game.day),
					oppSid: home ? game.awaySid : game.homeSid,
					home,
					neutralSite: !!game.neutralSite,
					conf: game.kind === "conf",
					result: undefined,
				});
			}
		}

		const conf = confs.get(school.cid);
		return {
			school: {
				sid: school.sid,
				region: school.region,
				name: school.name,
				abbrev: school.abbrev,
				colors: school.colors,
				conf: conf?.name ?? "",
				confAbbrev: conf?.abbrev ?? "",
				cid: school.cid,
			},
			season,
			seasons,
			record: ss
				? {
						won: ss.won,
						lost: ss.lost,
						wonConf: ss.wonConf,
						lostConf: ss.lostConf,
						rank: ranks.get(school.sid),
					}
				: undefined,
			roster,
			games,
			opponents: Object.fromEntries(
				[...new Set(games.map((game) => game.oppSid))].map((oppSid) => {
					const s = schools.get(oppSid);
					return [
						oppSid,
						{
							abbrev: s?.abbrev ?? "",
							region: s?.region ?? "",
							rank: ranks.get(oppSid),
						},
					];
				}),
			),
			schoolOptions: [...schools.values()]
				.map((s) => ({ sid: s.sid, abbrev: s.abbrev, region: s.region }))
				.sort((a, b) => a.region.localeCompare(b.region)),
			currentSeason: g.get("season"),
		};
	},
});
