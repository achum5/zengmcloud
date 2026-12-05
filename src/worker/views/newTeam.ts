import { idb } from "../db/index.ts";
import { g, helpers } from "../util/index.ts";
import { PHASE } from "../../common/constants.ts";
import { player, season, team } from "../core/index.ts";
import { orderBy } from "../../common/utils.ts";
import { getHistoryTeam } from "./teamHistory.ts";
import { getPlayoffsByConfBySeason } from "./frivolitiesTeamSeasons.ts";
import { defineView } from "../util/defineView.ts";
import { getTeamOvrOverride } from "../util/delayedTeamOvrs.ts";
import type { RouteParams } from "../../ui/router/types.ts";
import { collegeNewTeam } from "./collegeNewTeam.ts";
import { collegeLevelOn } from "../core/collegeLevel/season.ts";

export const getTeamOvr = async (tid: number) => {
	const playersAll = await idb.cache.players.indexGetAll("playersByTid", tid);
	const players = await player.formatAll(playersAll, {
		attrs: ["injury", "value"],
		ratings: ["ovr", "ovrs", "pos"],
		season: g.get("season"),
		fuzz: true,
		// Feeds team.ovr, never a screen.
		coarsenRatings: false,
	});
	return team.ovr(players);
};

const addHistoryAndPicksAndPlayers = async <T extends { tid: number }>(
	teams: T[],
) => {
	const teamsAugmented = [];

	const playoffsByConfBySeason = await getPlayoffsByConfBySeason();
	for (const t of teams) {
		const teamSeasons = await idb.merged.teamSeasons.getAll({ tid: t.tid });

		const historyTotal = getHistoryTeam(teamSeasons, playoffsByConfBySeason);
		const historyUser = getHistoryTeam(
			teamSeasons.filter(
				(teamSeason) => g.get("userTid", teamSeason.season) === teamSeason.tid,
			),
			playoffsByConfBySeason,
		);

		const draftPicksRaw = await idb.merged.draftPicks.getAll({ tid: t.tid });

		const draftPicks = await Promise.all(
			draftPicksRaw.map(async (dp) => {
				return {
					...dp,
					desc: await helpers.pickDesc(dp),
				};
			}),
		);

		const playersRaw = await idb.cache.players.indexGetAll(
			"playersByTid",
			t.tid,
		);
		const players = orderBy(
			await player.formatAll(playersRaw, {
				attrs: ["pid", "firstName", "lastName", "age", "watch", "value"],
				ratings: ["ovr", "pot", "pos", "skills"],
				season: g.get("season"),
				fuzz: true,
			}),
			"value",
			"desc",
		).slice(0, 5);

		teamsAugmented.push({
			...t,
			total: {
				won: historyTotal.totalWon,
				lost: historyTotal.totalLost,
				tied: historyTotal.totalTied,
				otl: historyTotal.totalOtl,
				winp: historyTotal.totalWinp,
				finalsAppearances: historyTotal.finalsAppearances,
				championships: historyTotal.championships,
				lastChampionship: historyTotal.lastChampionship,
			},
			user: {
				won: historyUser.totalWon,
				lost: historyUser.totalLost,
				tied: historyUser.totalTied,
				otl: historyUser.totalOtl,
				winp: historyUser.totalWinp,
				finalsAppearances: historyUser.finalsAppearances,
				championships: historyUser.championships,
				lastChampionship: historyUser.lastChampionship,
			},
			draftPicks,
			players,
		});
	}

	return teamsAugmented;
};

export default defineView({
	id: "newTeam",
	// "college": a pro league's college level's school picker.
	processInputs: (params: RouteParams<"newTeam">) => ({
		college: params.type === "college",
	}),
	load: async ({ inputs, updateEvents }) => {
		if (inputs.college && collegeLevelOn()) {
			if (
				updateEvents.has("firstRun") ||
				updateEvents.has("gameAttributes") ||
				updateEvents.has("newPhase")
			) {
				return { college: true as const, school: await collegeNewTeam() };
			}
			return;
		}

		// When switching teams, the "leagues" update event is sent out, so we want to ignore that because otherwise the UI flickers before redirecting
		if (!updateEvents.has("leagues")) {
			const rawTeams = await team.getFormattedAll({
				attrs: [
					"tid",
					"region",
					"name",
					"pop",
					"imgURL",
					"imgURLSmall",
					"cid",
					"abbrev",
				],
				seasonAttrs: [
					"winp",
					"won",
					"lost",
					"tied",
					"otl",
					"season",
					"playoffRoundsWon",
					"revenue",
				],
				season: g.get("season"),
				active: true,
				addDummySeason: true,
			});

			const teamsAll = helpers.addPopRank(rawTeams);

			const numActiveTeams = teamsAll.length;

			const expansionDraft = g.get("expansionDraft");
			const expansion =
				g.get("phase") === PHASE.EXPANSION_DRAFT &&
				expansionDraft.phase === "protection" &&
				expansionDraft.allowSwitchTeam;
			const expansionTids =
				expansionDraft.phase === "protection"
					? expansionDraft.expansionTids
					: []; // TypeScript bullshit
			const otherTeamsWantToHire = g.get("otherTeamsWantToHire");

			const t = await idb.cache.teams.get(g.get("userTid"));
			const disabled = t ? t.disabled : false;

			// Remove user's team (no re-hiring immediately after firing)
			let teams = teamsAll.filter((t) => t.tid !== g.get("userTid"));

			if (expansion) {
				// User team will always be first, cause expansion teams are at the end of the teams list
				teams = teams.filter((t) => expansionTids.includes(t.tid));
			} else if (
				g.get("college") &&
				(otherTeamsWantToHire || !g.get("godMode"))
			) {
				// College jobs: schools a step up when you're wanted, a step down when
				// you've been fired. Deterministic, so the list doesn't change on
				// reload.
				const prestige =
					(await idb.cache.teams.get(g.get("userTid")))?.prestige ?? 30;
				const teamPrestige = new Map(
					(await idb.cache.teams.getAll()).map((t2) => [
						t2.tid,
						t2.prestige ?? 30,
					]),
				);
				const prestigeOf = (tid: number) => teamPrestige.get(tid) ?? 30;
				const candidates = teams.filter((t2) =>
					otherTeamsWantToHire
						? prestigeOf(t2.tid) >= prestige - 10 &&
							prestigeOf(t2.tid) <= prestige + 25
						: prestigeOf(t2.tid) <= prestige - 10,
				);
				teams = orderBy(
					candidates.length >= 5 ? candidates : teams,
					(t2) => (t2.tid * 7919 + g.get("season")) % 101,
					"asc",
				).slice(0, 5);
			} else if (otherTeamsWantToHire) {
				// Deterministic random selection of teams
				teams = orderBy(teams, (t) => t.seasonAttrs.revenue % 10, "asc").slice(
					0,
					5,
				);
			} else if (!g.get("godMode")) {
				// If not in god mode, user must have been fired or team folded

				// Only get option of 5 worst
				teams = orderBy(teams, (t) => t.seasonAttrs.winp, "asc").slice(0, 5);
			}

			let orderedTeams = orderBy(teams, ["region", "name", "tid"]);
			if ((expansion && !g.get("gameOver")) || otherTeamsWantToHire) {
				// User team first!
				const userTeam = teamsAll.find((t) => t.tid === g.get("userTid"));
				if (userTeam) {
					orderedTeams = [
						userTeam,
						...orderedTeams.filter((t) => t !== userTeam),
					];
				}
			}

			const numPlayoffRounds = g.get("numGamesPlayoffSeries", "current").length;

			const playoffsByConf = await season.getPlayoffsByConf(g.get("season"));

			const teamsWithOvr = orderedTeams.map((t) => ({
				...t,
				ovr: 0,
				roundsWonText: helpers.roundsWonText({
					playoffRoundsWon: t.seasonAttrs.playoffRoundsWon,
					numPlayoffRounds,
					playoffsByConf,
				}),
			}));
			for (const t of teamsWithOvr) {
				t.ovr = await getTeamOvr(t.tid);
			}

			// "Team Ratings Delay": picking a team is a current-rating screen, so when
			// today's number is withheld it gets the newest one that isn't.
			const { display: teamOvr, ovrs: delayedOvrs } =
				await getTeamOvrOverride();
			const teamsWithDelayed = teamsWithOvr.map((t) => ({
				...t,
				ovrDelayed: delayedOvrs.get(t.tid),
			}));

			const finalTeams = await addHistoryAndPicksAndPlayers(teamsWithDelayed);

			return {
				college: undefined,
				school: undefined,
				confs: g.get("confs"),
				disabled,
				expansion,
				numActiveTeams,
				otherTeamsWantToHire,
				teamOvr,
				teams: finalTeams,
			};
		}
	},
});
