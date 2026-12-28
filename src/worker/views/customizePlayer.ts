import { PLAYER, PHASE } from "../../common/constants.ts";
import {
	COLLEGE_SEASONS,
	createdPlayerYear0,
	isCollegeTid,
	schoolTid,
} from "../../common/college.ts";
import { finances, player } from "../core/index.ts";
import { idb } from "../db/index.ts";
import { g, helpers } from "../util/index.ts";
import type {
	FlatContractInfo,
	PlayerWithoutKey,
	Player,
	TeamSeason,
} from "../../common/types.ts";
import { getCurrentContract } from "../../common/contracts.ts";
import {
	contractToSummary,
	getContractSummary,
	getRemainingContractSeasons,
	isFlatContract,
} from "../core/contract/index.ts";
import { getContractStartSeason } from "../util/getContractStartSeason.ts";
import { defineView } from "../util/defineView.ts";
import { last, orderBy } from "../../common/utils.ts";
import { upgradeFace } from "../util/face.ts";
import type { RouteParams } from "../../ui/router/types.ts";
import { hurtsOf } from "../../common/hurtGear.ts";
import { leagueGearBrands, leagueGearFor } from "../util/realGear.ts";
import { leagueShoeFor } from "../util/realShoes.ts";
import { realLooksThen } from "../util/realLooksThen.ts";
import { getTeamInfoBySeason } from "../util/getTeamInfoBySeason.ts";
import {
	cleanPlayerGear,
	type GearFrom,
	type GearSeason,
	type GearTeam,
	piecesOf,
} from "../../common/playerGear.ts";

const newCollegeYear0 = (bornYear: number) =>
	createdPlayerYear0(
		bornYear,
		g.get("season"),
		g.get("phase") > PHASE.PLAYOFFS,
	);

const processInputs = (params: RouteParams<"customizePlayer">) => {
	// Create A Player on the college side (customize_player/college): a new
	// player at a school.
	if (params.pid === "college" && g.get("collegeLevel")) {
		return { pid: null, type: "college" as const };
	}

	let pid: number | null = null;
	if (params.pid !== undefined) {
		pid = Number.parseInt(params.pid);
		if (Number.isNaN(pid) || pid < 0) {
			pid = null;
		}
	}

	let type: "clone" | "college" | undefined;
	if (params.type === "clone" && pid !== null) {
		type = "clone";
	}

	return {
		pid,
		type,
	};
};

export const formatPlayerRelativesList = (p: Player) => {
	const firstSeason = p.ratings[0].season;
	const lastSeason = last(p.ratings).season;

	return {
		pid: p.pid,
		firstName: p.firstName,
		lastName: p.lastName,
		firstSeason,
		lastSeason,
	};
};

export const finalizePlayersRelativesList = (
	players: ReturnType<typeof formatPlayerRelativesList>[],
) => {
	return orderBy(players, [
		"lastName",
		"firstName",
		"firstSeason",
		"lastSeason",
	]);
};

export default defineView({
	id: "customizePlayer",
	processInputs,
	load: async ({ inputs, updateEvents }) => {
		if (!g.get("godMode") && inputs.pid === null) {
			// https://stackoverflow.com/a/59923262/786644
			const returnValue = {
				errorMessage:
					"You can't create new players unless you enable God Mode.",
			};
			return returnValue;
		}

		if (updateEvents.has("firstRun")) {
			const teams = (await idb.cache.teams.getAll())
				.filter((t) => !t.disabled)
				.map((t) => {
					return {
						tid: t.tid,
						text: `${t.region} ${t.name}`,
					};
				});

			let appearanceOption;
			let originalTid;

			// What's shown in the contract fields, which is the current contract or contract demand
			let contract: FlatContractInfo | undefined;

			// Seasons of the current contract that can still be edited, for editing different amounts in different seasons
			let contractSeasons: { start: number; amounts: number[] } | undefined;

			// Usually only players on a team, but also players in a fantasy draft who were on a team, see getCurrentContract
			let hasCurrentContract = false;

			let p: PlayerWithoutKey;
			if (inputs.pid === null) {
				// Generate new player as basis
				const scoutingLevel = await finances.getLevelLastThree("scouting", {
					tid: g.get("userTid"),
				});
				const name = await player.name();
				p = player.generate(
					PLAYER.FREE_AGENT,
					20,
					g.get("phase") <= PHASE.DRAFT ? g.get("season") - 1 : g.get("season"),
					false,
					scoutingLevel,
					name,
				);
				appearanceOption = "Cartoon Face";
				p.imgURL = "http://";
				contract = p.contractDemand;
				if (inputs.type === "college") {
					// A freshman at the coach's school (any school, in the form).
					const schools = await idb.cache.schools.getAll();
					const userSid = g.get("userSid");
					const sid =
						userSid !== undefined && schools.some((s) => s.sid === userSid)
							? userSid
							: schools[0]?.sid;
					if (sid !== undefined) {
						const year0 = newCollegeYear0(p.born.year);
						p = player.generate(
							PLAYER.FREE_AGENT,
							19,
							year0 + COLLEGE_SEASONS - 1,
							false,
							scoutingLevel,
							name,
						);
						p.imgURL = "http://";
						p.tid = PLAYER.COLLEGE;
						p.school = { sid, year0: newCollegeYear0(p.born.year), nil: 0 };
						originalTid = PLAYER.COLLEGE;
					}
				}
			} else {
				// Load a player to edit
				const p2 = await idb.merged.players.get(inputs.pid);

				if (!p2) {
					// https://stackoverflow.com/a/59923262/786644
					const returnValue = {
						errorMessage: "Player not found.",
					};
					return returnValue;
				}

				// Copy because the player is edited below
				p = helpers.deepCopy(p2);

				contract = getContractSummary(p2);

				// Seasons that were already paid can't be changed
				const currentContract = getCurrentContract(p2);
				if (currentContract) {
					hasCurrentContract = true;
					const remaining = getRemainingContractSeasons(currentContract);
					if (remaining.amounts.length > 0) {
						contractSeasons = remaining;

						// The amount shown for a flat contract is what it is changed to starting at the first season that can still be edited, so show what it is then. That's different than the summary amount after the regular season, when the summary is still for this season.
						contract = {
							...contractToSummary(currentContract),
							amount: remaining.amounts[0]!,
						};
					}
				}

				await upgradeFace(p);

				if (p.imgURL.length > 0) {
					appearanceOption = "Image URL";
				} else {
					appearanceOption = "Cartoon Face";
					p.imgURL = "http://";
				}

				// A college player's team in the form is the college level
				// (PLAYER.COLLEGE), whether he's on a school's roster (its tid)
				// or between schools.
				if (isCollegeTid(p.tid)) {
					p.tid = PLAYER.COLLEGE;
				}

				originalTid = p.tid;

				if (inputs.type === "clone") {
					delete p.pid;
					p.awards = [];
					p.stats = [];
					p.draft = {
						...p.draft,
						round: 0,
						pick: 0,
						tid: -1,
						originalTid: -1,
						pot: 0,
						ovr: 0,
						skills: [],
					};
					p.contracts = [];
					delete p.owedByTids;
					contractSeasons = undefined;
					hasCurrentContract = false;
				}
			}

			// A college player (or recruit): his school where a pro's team is,
			// his NIL where a pro's contract is. A copy of him starts as a free
			// agent.
			let college:
				| {
						sid: number | undefined;
						nil: number;
						schools: { sid: number; text: string }[];
				  }
				| undefined;
			if (p.tid === PLAYER.COLLEGE) {
				if (inputs.type === "clone") {
					p.tid = PLAYER.FREE_AGENT;
					originalTid = undefined;
					delete p.school;
					delete p.recruit;
					delete p.recruitments;
					delete p.stay;
				} else {
					college = {
						sid: p.school?.sid,
						nil: p.school?.nil ?? 0,
						schools: orderBy(
							(await idb.cache.schools.getAll()).map((s) => ({
								sid: s.sid,
								text: `${s.region} ${s.name}`,
							})),
							["text", "sid"],
						),
					};
				}
			}

			const currentPlayers = await idb.cache.players.getAll();
			const pids = new Set(currentPlayers.map((p) => p.pid));

			for (const relative of p.relatives) {
				if (!pids.has(relative.pid)) {
					const pRelative = await idb.merged.players.get(relative.pid);
					if (pRelative) {
						currentPlayers.push(pRelative);
					}
				}
			}

			const playersRelativesList = finalizePlayersRelativesList(
				currentPlayers.map(formatPlayerRelativesList),
			);

			const initialAutoPos = player.pos(last(p.ratings));

			// The team whose uniform he is shown in with his gear: his own, or
			// the last he played for. A college player (PLAYER.COLLEGE in the
			// form, see above) wears his school's: the one he is at, signed
			// with, or leaving through the portal.
			let gearTeam: GearTeam | undefined;
			const gearTid =
				p.tid >= 0
					? p.tid
					: p.tid === PLAYER.COLLEGE && p.school
						? schoolTid(p.school.sid)
						: p.stats.findLast((row) => row.tid >= 0)?.tid;
			if (gearTid !== undefined) {
				const t = await idb.cache.teams.get(gearTid);
				if (t) {
					gearTeam = {
						colors: t.colors,
						...(t.jersey ? { jersey: t.jersey } : {}),
						...(t.jerseySkins ? { jerseySkins: t.jerseySkins } : {}),
						...(t.gear ? { gear: t.gear } : {}),
						region: t.region,
						name: t.name,
					};
				}
			}

			// And in each season before this one he played: the team he ended
			// it with, dressed as the 3D game dresses it in a game of that
			// season (see liveGame.ts) - its colors, name and jersey then, its
			// uniforms' pictures as Team Info had them (realLooks), no Team
			// Gear - his number then, and what the real man wore.
			// (Each season of his looks - see playerAppearance.ts - on no team
			// that season, in his team's today.)
			const gearSeasons: Record<number, GearSeason> = {};
			const looksSeasons = new Set(
				p.ratings
					.map((row) => row.season)
					.filter((season) => season < g.get("season")),
			);
			const rowsByTid = new Map<number, Promise<TeamSeason[]>>();
			const rowsOf = (tid: number) => {
				let rows = rowsByTid.get(tid);
				if (!rows) {
					rows = idb.merged.teamSeasons.getAll({ tid });
					rowsByTid.set(tid, rows);
				}
				return rows;
			};
			for (const season of looksSeasons) {
				const row = p.stats.findLast(
					(r) => !r.playoffs && r.tid >= 0 && r.season === season,
				);
				const [ts, t] = row
					? await Promise.all([
							getTeamInfoBySeason(row.tid, season),
							idb.cache.teams.get(row.tid),
						])
					: [];
				const then = ts ?? t;
				const jersey = ts?.jersey ?? t?.jersey;
				const jerseySkins =
					(row && realLooksThen(await rowsOf(row.tid), season)?.jerseySkins) ??
					t?.jerseySkins;
				const realShoe = leagueShoeFor(p, season, row?.tid);
				const realGear = leagueGearFor(p, season, row?.tid);
				gearSeasons[season] = {
					...(then
						? {
								team: {
									colors: then.colors,
									...(jersey ? { jersey } : {}),
									...(jerseySkins ? { jerseySkins } : {}),
									region: then.region,
									name: then.name,
								},
							}
						: {}),
					...(row?.jerseyNumber !== undefined
						? { jerseyNumber: row.jerseyNumber }
						: {}),
					...(realShoe !== undefined ? { realShoe } : {}),
					...(realGear ? { realGear } : {}),
					hurt: hurtsOf(p, season),
				};
			}

			// Whose gear his can be copied from: the players somebody has
			// changed it for.
			const gearFrom: GearFrom[] = [];
			for (const other of await idb.cache.players.getAll()) {
				const gear =
					other.pid === p.pid
						? undefined
						: piecesOf(cleanPlayerGear(other.gear));
				if (gear) {
					gearFrom.push({
						pid: other.pid,
						name: `${other.firstName} ${other.lastName}`,
						gear,
						// (Only some of it saved: what the rest is worked out from.)
						...(gear.whole
							? {}
							: {
									age: g.get("season") - other.born.year,
									realShoe: leagueShoeFor(other, g.get("season")),
									realGear: leagueGearFor(other, g.get("season")),
								}),
					});
				}
			}

			contract ??= {
				amount: g.get("minContract"),
				exp: g.get("season"),
			};

			// For a new contract, the seasons of the flat contract
			if (!contractSeasons) {
				const start = getContractStartSeason();
				const amounts = [];
				for (let s = start; s <= Math.max(contract.exp, start); s++) {
					amounts.push(contract.amount);
				}
				contractSeasons = { start, amounts };
			}

			return {
				appearanceOption,
				college,
				contract,
				contractSeasons,
				contractVariable: !isFlatContract(contractSeasons),
				gearFrom: orderBy(gearFrom, "name"),
				gearSeasons,
				gearTeam,
				hasCurrentContract,
				// The real shoes Real Team Info has him in this season, and those
				// it lists to pick from (see common/realShoes.ts).
				realShoe: leagueShoeFor(p, g.get("season")),
				// And what the real man wore this season (common/realGear.ts).
				realGear: leagueGearFor(p, g.get("season")),
				// And what he has been hurt lately, for what he wears for it.
				hurt: hurtsOf(p, g.get("season")),
				realGearBrands: leagueGearBrands(),
				realShoeList: Object.hasOwn(g, "realShoeList")
					? g.get("realShoeList")
					: {},
				// (What the league wore of them, for gear at random.)
				realShoesCommon: Object.hasOwn(g, "realShoesCommon")
					? g.get("realShoesCommon")
					: {},
				initialAutoPos,
				originalTid,
				p,
				playerMoodTraits: g.get("playerMoodTraits"),
				playersRelativesList,
				teams,
			};
		}
	},
});
