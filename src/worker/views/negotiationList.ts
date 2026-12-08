import { getLiveShown } from "../util/liveGameShown.ts";
import { PLAYER } from "../../common/constants.ts";
import { player, team } from "../core/index.ts";
import { idb } from "../db/index.ts";
import { g } from "../util/index.ts";
import addFirstNameShort from "../util/addFirstNameShort.ts";
import { addMood, FREE_AGENT_STATS } from "./freeAgents.ts";
import { defineView } from "../util/defineView.ts";
import type { RouteParams } from "../../ui/router/types.ts";
import { schoolTid } from "../../common/college.ts";
import { getCollegeLine } from "../core/collegeLevel/read.ts";
import { last } from "../../common/utils.ts";
import {
	isReturning,
	nilBudgetOf,
	nilCommitted,
	stayWhy,
	willingAt,
} from "../core/collegeLevel/stay.ts";
import { portalOpen } from "../core/collegeLevel/portal.ts";
import { chanceAtOffer, stockText } from "../core/collegeLevel/declare.ts";
import { adMove } from "../core/collegeLevel/athleticDirector.ts";
import { ROSTER_MAX } from "../core/collegeLevel/recruiting.ts";
import type { MoodTrait } from "../../common/types.ts";
import { collegeLevelPlayers } from "../core/collegeLevel/players.ts";

export const getNegotiationPids = async (tid: number) => {
	const negotiations = await idb.cache.negotiations.getAll();

	// Need to check tid for Multi Team Mode, might have other team's negotiations going on
	return new Set(
		negotiations
			.filter((negotiation) => negotiation.tid === tid)
			.map((negotiation) => negotiation.pid),
	);
};

const processInputs = (params: RouteParams<"negotiationList">) => ({
	// The college level's Stay or Leave: the school you coach's returning
	// players, each re-signed for next season's NIL.
	college: params.type === "college" && !!g.get("collegeLevel"),
});

const CLASS_NEXT = ["", "Fr", "So", "Jr", "Sr"];

// Stay or Leave on a pro league's college level (collegeLevel/stay.ts), as
// Re-sign Players: each returning player's ask is next season's NIL (one
// year), his mood is why he might leave and his odds of coming back at it.
// Anyone not signed when the transfer portal opens walks into it; one going
// pro who isn't signed enters the draft.
const collegeNegotiationList = async () => {
	const season = g.get("season");
	const userSid = g.get("userSid");
	const open = g.get("collegeStayOpen") === season;
	const stats = ["yearsWithTeam", ...FREE_AGENT_STATS] as const;
	const school =
		userSid === undefined ? undefined : await idb.cache.schools.get(userSid);
	const base = {
		college: true as const,
		draftPickAutoContract: true,
		open,
		portalOpen: portalOpen(),
		stats,
		userPlayers: [] as { ratings: { pos: string } }[],
	};
	if (!school) {
		return {
			...base,
			capSpace: 0,
			numRosterSpots: 0,
			payroll: 0,
			players: [],
			school: undefined,
			sumContracts: 0,
		};
	}

	const players = open
		? (await collegeLevelPlayers()).filter(
				(p) => p.school?.sid === school.sid && isReturning(p, season) && p.stay,
			)
		: [];

	// Signed for next season already: returners who agreed, and high
	// school signees.
	let nextSeason = 0;
	for (const tid of [PLAYER.COLLEGE, PLAYER.UNDRAFTED]) {
		for (const p of await idb.cache.players.indexGetAll("playersByTid", tid)) {
			if (p.school?.sid !== school.sid || p.school.exit !== undefined) {
				continue;
			}
			if (
				(p.school.year0 === season + 1 && !p.recruit) ||
				(p.stay?.season === season && p.stay.answer === "yes")
			) {
				nextSeason += 1;
			}
		}
	}

	const schools = await idb.cache.schools.getAll();
	const nameOf = (sid: number) => {
		const s = schools.find((s2) => s2.sid === sid);
		return s ? `${s.region} ${s.name}` : "";
	};

	const rows = [];
	for (const p of players.sort((a, b) => b.value - a.value)) {
		const stay = p.stay!;
		const ratings = last(p.ratings);
		const line = await getCollegeLine(p.pid, season);
		const gp = line?.gp ?? 0;
		const per = (x: number) => (gp > 0 ? x / gp : 0);
		const from = p.school!.from?.at(-1);
		// When and how he got here, as the pro page's Acquired column says
		// it: his own seasons here counted from then.
		const joined =
			from !== undefined
				? (p.school!.joined ?? p.school!.year0)
				: p.school!.year0;
		const acquired =
			from !== undefined
				? `Transferred from ${nameOf(from)} in ${joined}`
				: p.school!.recruited
					? `Signed out of high school in ${p.school!.year0}${p.school!.stars ? ` (${p.school!.stars}★)` : ""}`
					: `Joined in ${p.school!.year0}`;
		const why = stayWhy(stay);
		// (An offer still waiting for his answer: saved before he answered on
		// the spot, Alex 2026-12-08.)
		const status =
			stay.answer ??
			(stay.walk
				? ("walk" as const)
				: stay.draft && stay.offer !== undefined
					? ("offered" as const)
					: undefined);
		// His odds of coming back: at his ask, or at the offer he's mulling.
		const atNow = willingAt(stay, status === "offered" ? stay.offer : stay.ask);
		rows.push({
			pid: p.pid,
			// A school's tid, so the mood reads as with you.
			tid: schoolTid(school.sid),
			name: `${p.firstName} ${p.lastName}`,
			firstName: p.firstName,
			firstNameShort: undefined as string | undefined,
			lastName: p.lastName,
			age: season - p.born.year,
			face: p.face,
			imgURL: p.imgURL,
			watch: p.watch,
			injury: p.injury,
			jerseyNumber: undefined as string | undefined,
			ratings: {
				ovr: ratings.ovr,
				pot: ratings.pot,
				pos: ratings.pos,
				skills: ratings.skills,
			},
			stats: {
				yearsWithTeam: season - joined + 1,
				min: per(line?.min ?? 0),
				pts: per(line?.pts ?? 0),
				trb: per((line?.orb ?? 0) + (line?.drb ?? 0)),
				ast: per(line?.ast ?? 0),
				per: line?.per ?? 0,
			} as Record<(typeof stats)[number], number>,
			latestTransaction: acquired,
			latestTransactionSeason: joined,
			// NIL this season, as the old salary.
			lastSalary:
				p.school!.nil === undefined ? undefined : p.school!.nil / 1000,
			// His ask: one year of NIL. (Exp: his class next season.)
			contract: { amount: stay.ask / 1000, exp: season + 1, rookie: false },
			// BBGM's mood: each reason he'd leave, and his odds of coming back
			// at his ask.
			mood: {
				user: {
					components: {
						marketSize: 0,
						facilities: 0,
						teamPerformance: 0,
						hype: 0,
						loyalty: 0,
						trades: 0,
						playingTime: 0,
						rookieContract: 0,
						difficulty: 0,
						relatives: 0,
						custom: why.map(({ text, risk }) => ({
							text,
							amount:
								risk >= 0
									? -Math.max(1, Math.round(risk * 10))
									: Math.max(1, Math.round(-risk * 10)),
						})),
					},
					contractAmount: stay.ask,
					probWilling: atNow,
					traits: (p.moodTraits ?? []) as MoodTrait[],
					willing: status !== "no",
				},
			},
			stay: {
				// His class next season.
				year: CLASS_NEXT[season - p.school!.year0 + 2] ?? "Sr",
				// (A declared player's pitch can go higher: his NIL pull tops
				// out at three times his ask.)
				willingAt: (stay.draft ? [1, 1.5, 2, 3] : [1, 1.25, 1.5, 2]).map(
					(x) => ({
						nil: Math.round((stay.ask * x) / 5) * 5,
						pct: Math.round(willingAt(stay, stay.ask * x) * 100),
					}),
				),
				declared: !!stay.declared,
				// Going pro: where he stands, and his chance of going at what
				// he's been offered (declare.ts).
				draft: stay.draft
					? {
							chance: chanceAtOffer(stay.draft, stay.ask, stay.offer),
							pick: Math.round(stay.draft.pick),
							stock: stockText(stay.draft.pick),
						}
					: undefined,
				status,
				offer: stay.offer,
			},
		});
	}

	const nilBudget = nilBudgetOf(school);
	const committed = await nilCommitted(school.sid);
	const unsigned = rows.filter(
		(row) => row.stay.status === undefined && !row.stay.draft,
	);

	return {
		...base,
		// NIL left where a team has its cap space, NIL committed for next
		// season where it has its payroll.
		capSpace: (nilBudget - committed) / 1000,
		numRosterSpots: ROSTER_MAX - nextSeason,
		payroll: committed / 1000,
		players: rows,
		school: {
			sid: school.sid,
			tid: schoolTid(school.sid),
			abbrev: school.abbrev,
			region: school.region,
			name: school.name,
			nilBudget,
			adMove: Math.round(adMove(school) * 100),
			colors: school.colors,
		},
		// (Re-sign all leaves those going pro alone.)
		sumContracts:
			unsigned.reduce((sum, row) => sum + row.mood.user.contractAmount, 0) /
			1000,
	};
};

export default defineView({
	id: "negotiationList",
	processInputs,
	load: async ({ inputs }) => {
		if (inputs.college) {
			return await collegeNegotiationList();
		}

		const stats = ["yearsWithTeam", ...FREE_AGENT_STATS] as const;

		const userTid = g.get("userTid");

		const negotiationPids = await getNegotiationPids(userTid);

		const userPlayersAll = await idb.cache.players.indexGetAll(
			"playersByTid",
			userTid,
		);
		const playersAll = (
			await idb.cache.players.indexGetAll("playersByTid", PLAYER.FREE_AGENT)
		).filter((p) => negotiationPids.has(p.pid));

		const playersFiltered = await player.formatAll(playersAll, {
			liveShown: await getLiveShown(),
			attrs: [
				"pid",
				"name",
				"tid",
				"firstName",
				"lastName",
				"age",
				"injury",
				"jerseyNumber",
				"watch",
				"contract",
				"draft",
				"latestTransaction",
				"latestTransactionSeason",
				"lastSalary",
			],
			ratings: ["ovr", "pot", "skills", "pos"],
			stats,
			season: g.get("season"),
			tid: userTid,
			showNoStats: true,
			fuzz: true,
		});

		const players = addFirstNameShort(
			await addMood(playersFiltered, playersAll),
		);

		let sumContracts = 0;
		for (const p of players) {
			sumContracts += p.mood.user.contractAmount;
		}
		sumContracts /= 1000;

		const payroll = await team.getPayroll(userTid);
		const capSpace = (g.get("salaryCap") - payroll) / 1000;

		const userPlayers = await player.formatAll(userPlayersAll, {
			liveShown: await getLiveShown(),
			attrs: [],
			ratings: ["pos"],
			stats: [],
			season: g.get("season"),
		});

		return {
			capSpace,
			draftPickAutoContract: g.get("draftPickAutoContract"),
			numRosterSpots: g.get("maxRosterSize") - userPlayersAll.length,
			payroll: payroll / 1000,
			players,
			stats,
			sumContracts,
			userPlayers,
		};
	},
});
