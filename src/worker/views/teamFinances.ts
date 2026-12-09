import { getLiveShown } from "../util/liveGameShown.ts";
import { getContractAmount } from "../../common/contracts.ts";
import { capsForSeasons, salaryInSeason } from "../util/capsForSeasons.ts";
import { draft, finances, team } from "../core/index.ts";
import { idb } from "../db/index.ts";
import { g, helpers } from "../util/index.ts";
import { getPayrollSeason } from "../util/getPayrollSeason.ts";
import type { TeamSeason } from "../../common/types.ts";
import {
	defineView,
	type ViewArgs,
	type ViewInput,
} from "../util/defineView.ts";
import { getAutoTicketPriceByTid } from "../core/game/attendance.ts";
import addFirstNameShort from "../util/addFirstNameShort.ts";
import type { RouteParams } from "../../ui/router/types.ts";
import { validateOption, validateTeam } from "../util/processInputs.ts";
import { isSchoolTid, sidOfTid } from "../../common/college.ts";
import { moneyScale } from "../core/collegeLevel/nilMoney.ts";
import {
	autoSchoolLevel,
	autoSchoolTicketPrice,
	type SchoolExpenses,
	type SchoolRevenues,
} from "../../common/collegeBudget.ts";
import {
	schoolBudgetOf,
	schoolLevelsLastThree,
} from "../core/collegeLevel/budget.ts";
import {
	adMove,
	baseNilBudget,
	nilBudgetOf,
} from "../core/collegeLevel/athleticDirector.ts";
import { nilCommitted, projectedNilAsks } from "../core/collegeLevel/stay.ts";
import { SCHOOL_TOURNEY_ROUNDS } from "../util/schoolRoundsWon.ts";
import { dropdownKeys } from "../../common/dropdownKeys.ts";
import {
	getProjectedContractAmounts,
	projectNextContract,
} from "../util/projectedContracts.ts";
import { processDraftPicks } from "./draftPicks.ts";
import {
	loadContractValueContext,
	valueForPlayer,
} from "../util/contractValues.ts";
import { collegeLevelPlayers } from "../core/collegeLevel/players.ts";

// The school (by its tid) this device coaches.
const coachesHere = (tid: number) =>
	g.get("userSid") === sidOfTid(tid) &&
	(g.get("collegeUserSids") ?? []).includes(sidOfTid(tid));

const processInputs = (params: RouteParams<"teamFinances">) => {
	const show = validateOption(params.show, dropdownKeys.shows, "10");
	const tid = validateTeam(params.team, [], g.get("collegeLevel"));
	return { show, tid };
};

const updateTeamFinances = async ({
	inputs,
	updateEvents,
	prevInputs,
}: ViewArgs<typeof processInputs>) => {
	if (
		updateEvents.has("firstRun") ||
		updateEvents.has("gameSim") ||
		updateEvents.has("playerMovement") ||
		updateEvents.has("teamFinances") ||
		inputs.tid !== prevInputs?.tid ||
		inputs.show !== prevInputs?.show
	) {
		// A school (tid from common/college.ts): its players' NIL deals are its
		// contracts (team/getContracts.ts), measured against the NIL budget its
		// athletic director sets, with no cap, tax or draft picks.
		const school = isSchoolTid(inputs.tid)
			? await idb.cache.schools.get(sidOfTid(inputs.tid))
			: undefined;
		if (isSchoolTid(inputs.tid) && !school) {
			return { errorMessage: "Invalid team ID." };
		}
		const nilBudget = school ? nilBudgetOf(school) : 0;

		const contractsRaw = await team.getContracts(inputs.tid);
		let payroll = await team.getPayroll(contractsRaw);
		const luxuryTaxAmount = school
			? 0
			: finances.getLuxuryTaxAmount(payroll) / 1000;
		const minPayrollAmount = school
			? 0
			: finances.getMinPayrollAmount(payroll) / 1000;
		payroll /= 1000;

		let showInt;

		if (inputs.show === "all") {
			showInt = g.get("season") - g.get("startingSeason") + 1;
		} else {
			showInt = Number.parseInt(inputs.show);
		}

		// Same season as payroll, so seasons that are already paid are not shown
		const season = school ? g.get("season") : getPayrollSeason();

		// How many seasons into the future are contracts?
		let maxContractExp = -Infinity;
		for (const contract of contractsRaw) {
			if (contract.exp > maxContractExp) {
				maxContractExp = contract.exp;
			}
		}
		// (A school's deals are one year: this season and next.)
		const numSeasons = school
			? 2
			: Math.max(g.get("maxContractLength"), maxContractExp - season + 1);

		const salariesSeasons = [];
		for (let i = 0; i < numSeasons; i++) {
			salariesSeasons.push(season + i);
		}

		// The cap moves. In a real-players league scheduled events step the salary
		// cap, luxury tax and hard cap up every season, so measuring a 2030 column
		// against today's cap is wrong by a lot by the time you get there.
		//
		// FROM THE DATABASE, not idb.cache: the cache only ever holds the current
		// season's scheduled events, so a walk over it saw this season's own
		// pending change and nothing after it, and handed that one number to
		// every column from the second onward.
		const gameAttributeEvents = (
			await idb.merged.scheduledEvents.getAll()
		).filter((event) => event.type === "gameAttributes");
		const currentCaps = {
			salaryCap: g.get("salaryCap"),
			luxuryPayroll: g.get("luxuryPayroll"),
			minPayroll: g.get("minPayroll"),
			minContract: g.get("minContract"),
			maxContract: g.get("maxContract"),
			hardCapAmount: g.get("hardCapAmount"),
			hardCapTids: g.get("hardCapTids"),
			hardCapUseLuxuryTax: g.get("hardCapUseLuxuryTax"),
		};
		const capsBySeason = capsForSeasons({
			seasons: salariesSeasons,
			current: currentCaps,
			events: gameAttributeEvents,
			season: g.get("season"),
			phase: g.get("phase"),
		});

		// What a player would cost to keep once his current deal runs out. The
		// table otherwise just goes blank after a contract expires, which reads as
		// "free" when it usually means "the biggest bill coming". These are
		// projections, not commitments, so they are marked with an asterisk in the
		// UI and deliberately left OUT of the totals and cap space rows below -
		// those stay strictly what the team has actually committed.
		//
		// A school's players' deals are a year long, so theirs is next season's
		// NIL if he's back: what he'd ask (collegeLevel/stay.ts).
		const projectedAmounts = school
			? undefined
			: await getProjectedContractAmounts();
		const projectedNil = school
			? await projectedNilAsks(school.sid)
			: undefined;
		const rosterByPid = new Map(
			(await idb.cache.players.indexGetAll("playersByTid", inputs.tid)).map(
				(p) => [p.pid, p],
			),
		);
		const lastSeasonShown = season + numSeasons - 1;

		// How much of this season's production each contract has bought so far,
		// priced against the rest of the league (see util/contractValues.ts). This
		// page only has one team loaded, so unlike the player tables it has to go
		// and read the league to calibrate.
		const contractValueContext = school
			? undefined
			: await loadContractValueContext(g.get("season"));
		const currentSeasonStats = (pid: number) => {
			const p = rosterByPid.get(pid);
			return p?.stats.findLast(
				(row: any) => row.season === g.get("season") && !row.playoffs,
			);
		};

		// Convert contract objects into table rows
		const contractTotals = Array(numSeasons).fill(0);
		const contracts = addFirstNameShort(
			contractsRaw.map((contract) => {
				const amounts: (number | undefined)[] = [];

				for (let i = season; i <= contract.exp; i++) {
					// undefined for seasons the contract doesn't cover, like the current season for a rookie drafted after the regular season, or before a school's signee's deal starts
					const amountRaw = getContractAmount(contract, i);
					if (amountRaw === undefined) {
						amounts.push(undefined);
						continue;
					}
					const amount = amountRaw / 1000;
					amounts.push(amount);
					if (contractTotals[i - season] !== undefined) {
						contractTotals[i - season] += amount;
					}
				}

				// Released players are gone - there is no next contract to project,
				// only the dead money already in `amounts`.
				const projected: (number | undefined)[] =
					Array(numSeasons).fill(undefined);
				const p = rosterByPid.get(contract.pid);
				const nextNil = projectedNil?.get(contract.pid);
				if (nextNil !== undefined && contract.exp < lastSeasonShown) {
					projected[contract.exp + 1 - season] = nextNil / 1000;
				} else if (
					p &&
					projectedAmounts &&
					!contract.released &&
					contract.exp < lastSeasonShown
				) {
					const next = projectNextContract(p, projectedAmounts);
					const start = Math.max(season, contract.exp + 1);
					// (Priced against today's cap, so paid in the money of the season
					// it starts in - the max then, if it is a max deal.)
					const amount = salaryInSeason(
						next.amount,
						currentCaps,
						capsBySeason[start - season]!,
					);
					for (
						let i = start;
						i < start + next.years && i <= lastSeasonShown;
						i++
					) {
						projected[i - season] = amount / 1000;
					}
				}

				return {
					pid: contract.pid,
					firstName: contract.firstName,
					lastName: contract.lastName,
					skills: contract.skills,
					pos: contract.pos,
					injury: contract.injury,
					jerseyNumber: contract.jerseyNumber,
					watch: contract.watch,
					released: contract.released,
					offered: false,
					amounts,
					amountsProjected: projected,
					// (A school's: of its NIL budget.)
					capPct:
						(100 *
							(school ? (contract.amounts.at(-1) ?? 0) : contract.amount)) /
						(school ? Math.max(nilBudget, 1) : g.get("salaryCap")),
					// Released players are excluded on purpose: dead money bought no
					// production at all, so "was it good value" is not a question
					// with an answer, and a big negative would just be noise.
					contractValue:
						contract.released || !contractValueContext
							? undefined
							: valueForPlayer(
									{
										pid: contract.pid,
										salary: contract.amount / 1000,
										stats: currentSeasonStats(contract.pid),
									},
									contractValueContext,
								),
				};
			}),
		);

		// A school's offers out to recruits and transfers: not signed, so shown
		// like a projected salary, for next season, but counted unless the coach
		// unticks one, since they come out of its NIL budget.
		if (school) {
			const offered = (await collegeLevelPlayers()).filter(
				(p) => p.recruit?.coached?.[school.sid]?.offer !== undefined,
			);
			for (const p of addFirstNameShort(
				offered.map((p) => ({
					...p,
					...p.ratings.at(-1)!,
				})),
			)) {
				const offer = p.recruit!.coached![school.sid]!.offer! / 1000;
				contracts.push({
					pid: p.pid,
					firstName: p.firstName,
					firstNameShort: p.firstNameShort,
					lastName: p.lastName,
					skills: p.skills,
					pos: p.pos,
					injury: p.injury,
					jerseyNumber: undefined,
					watch: p.watch ?? 0,
					released: false,
					offered: true,
					amounts: [],
					amountsProjected: [undefined, offer],
					capPct: (100 * offer * 1000) / Math.max(nilBudget, 1),
					contractValue: undefined,
				});
			}
		}

		// The picks this team owns, priced at the rookie scale.
		//
		// A pick is money the team has all but committed - the salary is fixed by
		// the slot the moment it's used - but it isn't on the books yet, so it's
		// presented the same way an expiring player's next deal is: shown, marked,
		// and left out of the committed totals unless it's checked in.
		//
		// The draft is held AFTER its season ends, so a pick in draft year Y first
		// costs money in Y+1.
		const rookieSalaries = draft.getRookieSalaries();
		const numActiveTeams = g.get("numActiveTeams");
		const draftPicksRaw = await idb.cache.draftPicks.indexGetAll(
			"draftPicksByTid",
			inputs.tid,
		);
		const draftPicks = (await processDraftPicks(draftPicksRaw)).draftPicks
			.map((dp) => {
				// A pick's number is known once the order is set; before that the
				// Draft Picks page's projection is the best estimate there is, and
				// it's what the slot money has to be read off.
				const pickInRound = dp.pick > 0 ? dp.pick : dp.projectedPick;
				const slot =
					pickInRound === undefined
						? undefined
						: (dp.round - 1) * numActiveTeams + pickInRound;
				const amount =
					slot === undefined ? undefined : rookieSalaries[slot - 1];

				const amounts: (number | undefined)[] =
					Array(numSeasons).fill(undefined);
				if (amount !== undefined && typeof dp.season === "number") {
					const start = dp.season + 1;
					const length = draft.getRookieContractLength(dp.round);
					for (let year = start; year < start + length; year++) {
						const i = year - season;
						if (i >= 0 && i < numSeasons) {
							amounts[i] = amount / 1000;
						}
					}
				}

				return {
					dpid: dp.dpid,
					season: dp.season,
					round: dp.round,
					pick: dp.pick,
					projectedPick: dp.projectedPick,
					originalAbbrev: dp.originalAbbrev,
					originalTid: dp.originalTid,
					slot,
					amount: amount === undefined ? undefined : amount / 1000,
					capPct:
						amount === undefined ? 0 : (100 * amount) / g.get("salaryCap"),
					amounts,
				};
			})
			// A pick whose rookie deal starts past the last column has nothing to
			// show in this table; the Draft Picks page has the full list.
			.filter((dp) => dp.amounts.some((x) => x !== undefined))
			.sort(
				(a, b) =>
					(typeof a.season === "number" ? a.season : Infinity) -
						(typeof b.season === "number" ? b.season : Infinity) ||
					a.round - b.round ||
					(a.slot ?? Infinity) - (b.slot ?? Infinity),
			);

		// (A game still being played live on somebody's screen isn't in this
		// season's record yet.)
		const liveShown = await getLiveShown();
		const teamSeasons = (
			await idb.merged.teamSeasons.getAll({ tid: inputs.tid })
		)
			.map((ts) => (liveShown ? liveShown.teamSeason(ts) : ts))
			.reverse() // Most recent season first
			.map((teamSeason) => {
				// Add in luxuryTaxShare if it's missing
				return {
					...teamSeason,
					revenues: {
						...teamSeason.revenues,
						luxuryTaxShare: teamSeason.revenues.luxuryTaxShare ?? 0,
					},
				};
			});

		const formatRevenueExpenses = (teamSeason: TeamSeason) => {
			// (A school's money types are its own: SchoolRevenues/SchoolExpenses.)
			const output = {} as Record<
				| `expenses${Capitalize<keyof TeamSeason["expenses"]>}`
				| `revenues${Capitalize<keyof TeamSeason["revenues"]>}`
				| `expenses${Capitalize<keyof SchoolExpenses>}`
				| `revenues${Capitalize<keyof SchoolRevenues>}`,
				number
			>;
			for (const [key, value] of helpers.entries(teamSeason.revenues)) {
				const outputKey = `revenues${helpers.upperCaseFirstLetter(
					key,
				)}` as const;
				output[outputKey] = value;
			}
			for (const [key, value] of helpers.entries(teamSeason.expenses)) {
				const outputKey = `expenses${helpers.upperCaseFirstLetter(
					key,
				)}` as const;
				output[outputKey] = value;
			}
			return output;
		};

		const barData = teamSeasons.slice(0, showInt).map((teamSeason) => {
			const att = teamSeason.att / teamSeason.gpHome;

			const numPlayoffRounds = school
				? SCHOOL_TOURNEY_ROUNDS
				: g.get("numGamesPlayoffSeries", teamSeason.season).length;

			const champ = teamSeason.playoffRoundsWon >= numPlayoffRounds;

			const row = {
				season: teamSeason.season,
				champ,
				att,
				cash: teamSeason.cash / 1000, // convert to millions
				won: teamSeason.won,
				// (A school's prestige as the season started, 0-1 like hype.)
				hype: school
					? ((teamSeason as { prestige?: number }).prestige ?? 0) / 100
					: teamSeason.hype,
				pop: teamSeason.pop,
				...formatRevenueExpenses(teamSeason),
			};

			return row;
		});

		// Pad with 0s
		while (barData.length > 0 && barData.length < showInt) {
			const row = helpers.deepCopy(barData.at(-1)!);
			row.season -= 1;
			for (const key of helpers.keys(row)) {
				if (key !== "season" && key !== "champ") {
					row[key] = 0;
				}
			}
			barData.push(row);
		}

		// Get stuff for the finances form
		const tTemp = await team.getFormatted({
			attrs: ["budget", "adjustForInflation", "autoTicketPrice"],
			seasonAttrs: ["expenses"],
			season: g.get("season"),
			tid: inputs.tid,
			addDummySeason: true,
		});

		if (!tTemp) {
			throw new Error("Team not found");
		}

		const t = tTemp as typeof tTemp & {
			autoTicketPrice: boolean;
			expenseLevelsLastThree: TeamSeason["expenseLevels"];
		};

		// Only a school's own coach sets its budget.
		const editable = school
			? coachesHere(inputs.tid)
			: g.get("userTids").includes(inputs.tid);

		// undefined is true (for upgrades), and AI teams are always true
		t.autoTicketPrice = t.autoTicketPrice !== false || !editable;

		// Undo reverse from above
		const teamSeasonsLastThree = teamSeasons.slice(0, 3).reverse();
		t.expenseLevelsLastThree = school
			? await schoolLevelsLastThree(school)
			: {
					coaching: await finances.getLevelLastThree("coaching", {
						tid: inputs.tid,
						teamSeasons: teamSeasonsLastThree,
					}),
					facilities: await finances.getLevelLastThree("facilities", {
						tid: inputs.tid,
						teamSeasons: teamSeasonsLastThree,
					}),
					health: await finances.getLevelLastThree("health", {
						tid: inputs.tid,
						teamSeasons: teamSeasonsLastThree,
					}),
					scouting: await finances.getLevelLastThree("scouting", {
						tid: inputs.tid,
						teamSeasons: teamSeasonsLastThree,
					}),
				};

		const maxStadiumCapacity = teamSeasons.reduce((max, teamSeason) => {
			if (teamSeason.stadiumCapacity > max) {
				return teamSeason.stadiumCapacity;
			}

			return max;
		}, 0);

		const autoTicketPrice = school
			? autoSchoolTicketPrice(school.prestige, moneyScale())
			: await getAutoTicketPriceByTid(inputs.tid);

		const otherTeamTicketPrices = [];
		if (school) {
			for (const s of await idb.cache.schools.getAll()) {
				if (s.sid !== school.sid) {
					otherTeamTicketPrices.push(schoolBudgetOf(s).ticketPrice);
				}
			}
		}
		const teams = school ? [] : await idb.cache.teams.getAll();
		for (const t of teams) {
			if (!t.disabled && t.tid !== inputs.tid) {
				if (t.autoTicketPrice) {
					otherTeamTicketPrices.push(await getAutoTicketPriceByTid(t.tid));
				} else {
					otherTeamTicketPrices.push(t.budget.ticketPrice);
				}
			}
		}
		otherTeamTicketPrices.sort((a, b) => b - a);

		return {
			autoTicketPrice,
			tid: inputs.tid,
			show: inputs.show,
			minPayrollAmount,
			luxuryTaxAmount,
			maxStadiumCapacity,
			t,
			barData,
			payroll,
			contracts,
			draftPicks,
			contractTotals,
			salariesSeasons,
			capsBySeason,
			otherTeamTicketPrices,
			// A school's NIL budget and the athletic director who sets it.
			school: school
				? {
						nilBudget: nilBudget / 1000,
						committed: (await nilCommitted(school.sid)) / 1000,
						baseBudget: baseNilBudget(school.prestige) / 1000,
						moneyScale: moneyScale(),
						adMove: adMove(school),
						adGrades: school.adGrades ?? [],
						prestige: school.prestige,
						autoLevel: autoSchoolLevel(school.facilities),
						editable,
						numGames: Math.max(35, ...barData.map((row) => row.won)),
					}
				: undefined,
		};
	}
};

// Which rows the salary table is counting for this team. Cosmetic, cheap, and
// deliberately outside updateTeamFinances's guard: it has to arrive on the
// first render, and it costs nothing to hand over every time.
//
// Only ever for the team THIS DEVICE is playing. In a multiplayer league
// everyone runs multi-team mode, so every human team is in userTids and any
// check looser than this would put a league-mate's cap sheet on your screen
// with their ticks in it. Every other team - human or not - reads as a plain
// CPU team here.
//
// A school's: only the one this device coaches.
const updatePlan = (inputs: ViewInput<typeof processInputs>) => ({
	plan: (
		isSchoolTid(inputs.tid)
			? coachesHere(inputs.tid)
			: inputs.tid === g.get("userTid")
	)
		? g.get("teamFinancesPlan")[inputs.tid]
		: undefined,
});

export default defineView({
	id: "teamFinances",
	processInputs,
	load: async (args) => {
		return Object.assign(
			{},
			await updateTeamFinances(args),
			updatePlan(args.inputs),
		);
	},
});
