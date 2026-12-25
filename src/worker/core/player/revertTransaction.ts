import { PHASE, PLAYER } from "../../../common/constants.ts";
import { idb } from "../../db/index.ts";
import { changeTracker } from "../../db/changeTracker.ts";
import {
	g,
	helpers,
	local,
	lock,
	sim,
	toUI,
	updatePlayMenu,
} from "../../util/index.ts";
import type {
	Contract,
	EventBBGM,
	FaDayResultItem,
	FaDayResults,
	FlatContractInfo,
	Player,
	TransactionRevert,
} from "../../../common/types.ts";
import {
	getContractExp,
	getCurrentContract,
	getNearestContractAmount,
} from "../../../common/contracts.ts";
import { maxBy } from "../../../common/utils.ts";
import {
	createContract,
	getContractSummary,
	updateOwedByTids,
} from "../contract/index.ts";
import { getPayrollSeason } from "../../util/getPayrollSeason.ts";
import { freeAgents, player, team } from "../index.ts";
import { actualPhase } from "../../util/actualPhase.ts";
import { getNumPlayersTradedAwayNormalizedAll } from "./getNumPlayersTradedAwayNormalized.ts";
import { getTeammateJerseyNumbers } from "./genJerseyNumber.ts";
import { recomputeLocalUITeamOvrs } from "../../util/recomputeLocalUITeamOvrs.ts";
import genContract from "./genContract.ts";
import getRookieSalaries from "../draft/getRookieSalaries.ts";
import getRookieContractLength from "../draft/getRookieContractLength.ts";

type SigningEvent = Extract<EventBBGM, { type: "freeAgent" | "reSigned" }>;

const NO_DATA = "This move doesn't have the data needed to revert it.";

// Whether a season's games are all played, so anything paid or earned in it is
// history rather than something a revert can take back.
const seasonOver = (season: number) =>
	season < g.get("season") ||
	(season === g.get("season") && actualPhase() > PHASE.PLAYOFFS);

// Whether a contract is the one this signing gave him: the contract records
// its signing event, or, for one that doesn't (like a contract from before
// contracts recorded it), it has the event's terms.
const isSigningContract = (contract: Contract, event: SigningEvent) => {
	if (contract.eid !== undefined) {
		return contract.eid === event.eid;
	}
	return (
		event.contract !== undefined &&
		contract.amounts[0] === event.contract.amount &&
		getContractExp(contract) === event.contract.exp
	);
};

// Still the deal as signed - same amount every season through the same
// expiration - rather than edited since, in God Mode.
const isUnedited = (contract: Contract, terms: FlatContractInfo) =>
	getContractExp(contract) === terms.exp &&
	contract.amounts.every((amount) => amount === terms.amount);

// A contract demand from the contract summary a move saved, without what only
// events from before p.contracts carried
const askingFor = ({
	amount,
	exp,
	rookie,
}: TransactionRevert["before"]["contract"]): FlatContractInfo => {
	const contractDemand: FlatContractInfo = { amount, exp };
	if (rookie) {
		contractDemand.rookie = true;
	}
	return contractDemand;
};

// His transactions log without the entry a signing added, if it added one.
const transactionsWithout = (p: Player, eid: number) =>
	(p.transactions ?? []).filter(
		(row) => !(row.type === "freeAgent" && row.eid === eid),
	);

// The contract a release left this team owing him, if it still does
const owedContracts = (p: Player, tid: number) =>
	p.contracts.filter((contract) => contract.endedEarly?.tid === tid);

const signingError = (
	event: SigningEvent,
	revert: TransactionRevert,
	p: Player,
	name: string,
	him: string,
) => {
	const terms = event.contract;
	if (!terms) {
		return NO_DATA;
	}
	if (p.tid !== event.tids[0]) {
		return `${name} is no longer on the team that signed ${him}.`;
	}
	const contract = getCurrentContract(p);
	if (!contract || !isSigningContract(contract, event)) {
		return `${name} has signed a new contract since.`;
	}
	if (transactionsWithout(p, event.eid).length !== revert.numTransactions) {
		return `${name} has moved since.`;
	}

	// A season of the deal that is over was paid and played under it. Taking
	// the deal back now would have to unwrite that, which a revert doesn't do.
	if (seasonOver(contract.start)) {
		return `${name} has already played a full season under this contract.`;
	}
	if (!isUnedited(contract, terms)) {
		return `${name}'s salary history has been edited since.`;
	}
};

const releaseError = async (
	tid: number,
	revert: TransactionRevert,
	p: Player,
	name: string,
) => {
	if (p.tid !== PLAYER.FREE_AGENT) {
		return `${name} is no longer a free agent.`;
	}
	if ((p.transactions?.length ?? 0) !== revert.numTransactions) {
		return `${name} has moved since.`;
	}

	const t = await idb.cache.teams.get(tid);
	if (!t || t.disabled) {
		return "The team that made this release is no longer active.";
	}

	// Back on the team means back under the old contract, so it has to still be
	// one a rostered player can hold: not expired, and not one the re-signing
	// period has already dealt with.
	const contract = revert.before.contract;
	const season = g.get("season");
	const phase = actualPhase();
	if (
		contract.exp < season ||
		(contract.exp === season && phase >= PHASE.RESIGN_PLAYERS)
	) {
		return `${name}'s old contract has run out.`;
	}

	// The dead money it booked has to still be on the books to take back - or
	// have come off them only because the contract's last season ended.
	if (
		revert.deadMoney &&
		owedContracts(p, tid).length === 0 &&
		!(contract.exp <= season && phase >= PHASE.DRAFT_LOTTERY)
	) {
		return `${name}'s dead money is no longer on the books.`;
	}
};

const draftPickError = async (
	event: EventBBGM,
	revert: TransactionRevert,
	p: Player,
	name: string,
	him: string,
) => {
	const { dp, contract } = revert;
	if (!dp || !contract || !revert.before.draft) {
		return NO_DATA;
	}

	// Mid-draft only: once the draft ends, the pick has nowhere to go back to.
	if (g.get("phase") !== PHASE.DRAFT || event.season !== g.get("season")) {
		return "A draft pick can only be reverted during its draft.";
	}
	if (lock.get("drafting")) {
		return "Wait for the picks in progress to finish.";
	}

	if (p.tid !== dp.tid || p.draft.dpid !== dp.dpid) {
		return `${name} is no longer on the team that drafted ${him}.`;
	}
	const summary = getContractSummary(p);
	if (
		!summary ||
		summary.amount !== contract.amount ||
		summary.exp !== contract.exp
	) {
		return `${name} has signed a new contract since.`;
	}
	const transactions = p.transactions ?? [];
	const last = transactions.at(-1);
	if (
		transactions.length !== revert.numTransactions + 1 ||
		last?.type !== "draft" ||
		last.season !== event.season
	) {
		return `${name} has moved since.`;
	}
	const current = getCurrentContract(p);
	if (current && !isUnedited(current, contract)) {
		return `${name}'s salary history has been edited since.`;
	}

	// A spent pick is deleted, so it existing again means something else
	// already put it back.
	if (await idb.cache.draftPicks.get(dp.dpid)) {
		return "That pick is already back on the board.";
	}
};

// A move logged before moves saved how they found the player (or by a device
// still on an older version) carries no snapshot. What it changed can mostly
// be read back from what the league still records - his transactions log,
// the dead money row a release left, the pick his draft info names - so it
// gets a snapshot rebuilt from those, and then the same checks and the same
// undo as any other move. What can't be read back is what he asked for as a
// free agent and his playing time setting, so a rebuilt signing puts him back
// in free agency asking what the market says now, and a rebuilt release puts
// him back at normal playing time. Undefined when the move can't be rebuilt.
const rebuildRevert = async (
	event: EventBBGM,
	p: Player,
	tid: number,
): Promise<TransactionRevert | undefined> => {
	const transactions = p.transactions ?? [];

	if (event.type === "freeAgent" || event.type === "reSigned") {
		if (!event.contract) {
			return;
		}

		let phase;
		let numTransactions;
		const entryIndex = transactions.findIndex(
			(row) => row.type === "freeAgent" && row.eid === event.eid,
		);
		if (entryIndex >= 0) {
			// A free agent signing dates itself with the entry it added.
			const entry = transactions[entryIndex]!;
			phase = entry.phase;
			numTransactions = entryIndex;
		} else if (
			event.type === "reSigned" ||
			(p.draft.year === event.season && p.draft.tid === tid)
		) {
			// Re-signings and a draft pick's first deal add no entry, and both
			// come after the season, so the deal starts next season. Anything in
			// his log from that point on means he has moved since.
			phase = PHASE.RESIGN_PLAYERS;
			const movedSince = transactions.some(
				(row) =>
					row.season > event.season ||
					(row.season === event.season && row.phase >= PHASE.RESIGN_PLAYERS),
			);
			numTransactions = movedSince ? -1 : transactions.length;
		} else {
			return;
		}

		const revert: TransactionRevert = {
			phase,
			// Not a free agent as far as the undo is concerned: what he asked for
			// then is gone, so he asks the market again.
			before: {
				tid,
				contract: {
					amount: event.contract.amount,
					exp: event.contract.exp,
				},
				numDaysFreeAgent: 0,
				gamesUntilTradable: 0,
				ptModifier: 1,
				yearsFreeAgent: p.yearsFreeAgent,
			},
			numTransactions,
		};
		if (p.jerseyNumber !== undefined) {
			revert.before.jerseyNumber = p.jerseyNumber;
		}
		if (event.type === "reSigned" && g.get("userTids").includes(tid)) {
			revert.negotiationTid = tid;
		}
		return revert;
	}

	if (event.type === "release") {
		// His old contract is the one the release left the team owing - which
		// only a release that cost something did.
		const owed = owedContracts(p, tid);
		if (owed.length !== 1) {
			return;
		}
		const owedContract = owed[0]!;

		// The last team his log has him joining must be this one, or he has
		// been somewhere else since.
		const last = transactions.at(-1);
		const revert: TransactionRevert = {
			phase: actualPhase(),
			before: {
				tid,
				contract: {
					amount: getNearestContractAmount(owedContract, getPayrollSeason()),
					exp: getContractExp(owedContract),
				},
				numDaysFreeAgent: 0,
				gamesUntilTradable: p.gamesUntilTradable,
				...(p.tradableOn !== undefined ? { tradableOn: p.tradableOn } : {}),
				ptModifier: 1,
				yearsFreeAgent: 0,
			},
			numTransactions:
				last === undefined || last.tid === tid ? transactions.length : -1,
			deadMoney: true,
		};
		if (p.jerseyNumber !== undefined) {
			revert.before.jerseyNumber = p.jerseyNumber;
		}
		return revert;
	}

	if (event.type === "draft") {
		const entryIndex = transactions.findLastIndex(
			(row) =>
				row.type === "draft" &&
				row.season === event.season &&
				row.phase === PHASE.DRAFT,
		);
		const { dpid } = p.draft;
		if (
			entryIndex < 0 ||
			dpid === undefined ||
			p.draft.year !== event.season ||
			p.draft.tid !== tid
		) {
			return;
		}

		// The contract the pick gave him, worked out the way the pick did.
		let contract: FlatContractInfo;
		if (!g.get("draftPickAutoContract")) {
			contract = { amount: g.get("minContract"), exp: event.season };
		} else {
			const i =
				p.draft.pick - 1 + g.get("numActiveTeams") * (p.draft.round - 1);
			contract = {
				amount: getRookieSalaries()[i] ?? g.get("minContract"),
				exp:
					event.season +
					(g.get("salaryCapType") !== "hard"
						? getRookieContractLength(p.draft.round)
						: 0),
				rookie: true,
			};
		}

		const revert: TransactionRevert = {
			phase: PHASE.DRAFT,
			before: {
				tid: PLAYER.UNDRAFTED,
				contract: genContract(p, false),
				numDaysFreeAgent: p.numDaysFreeAgent,
				gamesUntilTradable: p.gamesUntilTradable,
				...(p.tradableOn !== undefined ? { tradableOn: p.tradableOn } : {}),
				ptModifier: p.ptModifier,
				yearsFreeAgent: p.yearsFreeAgent,
				draft: {
					round: 0,
					pick: 0,
					tid: -1,
					originalTid: -1,
					year: event.season,
					pot: 0,
					ovr: 0,
					skills: [],
				},
			},
			numTransactions: entryIndex,
			contract,
			dp: {
				dpid,
				tid: p.draft.tid,
				originalTid: p.draft.originalTid,
				round: p.draft.round,
				pick: p.draft.pick,
				season: event.season,
			},
		};
		if (p.jerseyNumber !== undefined) {
			revert.before.jerseyNumber = p.jerseyNumber;
		}
		return revert;
	}
};

// Whether the move behind an event can still be taken back, and the player it
// moved if so. Like a trade, it's all-or-nothing: only while the player is
// exactly where the move left him, under the deal it gave him, with nothing
// done to him since. The moment anything has built on the move, undoing it
// would no longer restore the world before it, just scramble the world after
// it - so it isn't revertable and the reason says what changed.
export const planTransactionRevert = async (
	event: EventBBGM,
): Promise<
	| {
			p: Player;
			revert: TransactionRevert;
	  }
	| {
			error: string;
	  }
> => {
	if (
		event.type !== "freeAgent" &&
		event.type !== "reSigned" &&
		event.type !== "release" &&
		event.type !== "draft"
	) {
		return { error: "Only signings, releases and draft picks revert here." };
	}

	if (g.get("college")) {
		return { error: "Moves can't be reverted in a college league." };
	}

	// Fantasy and expansion drafts rebuild the league around themselves.
	if (g.get("phase") < PHASE.PRESEASON) {
		return { error: "Moves can't be reverted during this draft." };
	}

	const pid = event.pids?.[0];
	const tid = event.tids?.[0];
	if (pid === undefined || tid === undefined) {
		return { error: NO_DATA };
	}

	if (sim.isActive()) {
		return { error: "Wait for the games in progress to finish." };
	}

	// Retired and deleted players are not in the cache, and neither can come
	// back anyway.
	const p = await idb.cache.players.get(pid);
	if (!p) {
		return { error: "That player is no longer in the league." };
	}

	const revert = event.revert ?? (await rebuildRevert(event, p, tid));
	if (!revert) {
		return { error: NO_DATA };
	}

	const name = `${p.firstName} ${p.lastName}`;
	const him = helpers.pronoun(g.get("gender"), "him");

	let error;
	if (event.type === "release") {
		error = await releaseError(tid, revert, p, name);
	} else if (event.type === "draft") {
		error = await draftPickError(event, revert, p, name, him);
	} else if (event.type === "freeAgent" || event.type === "reSigned") {
		error = signingError(event, revert, p, name, him);
	}
	if (error !== undefined) {
		return { error };
	}

	return { p, revert };
};

// A team that keeps its roster sorted re-sorts around whoever came or went,
// as after a trade.
const sortRoster = async (tid: number) => {
	const t = await idb.cache.teams.get(tid);
	const onlyNewPlayers =
		g.get("userTids").includes(tid) &&
		!g.get("spectator") &&
		t !== undefined &&
		!t.keepRosterSorted;
	await team.rosterAutoSort(tid, onlyNewPlayers);
};

const restoreJerseyNumber = (p: Player, jerseyNumber: string | undefined) => {
	if (jerseyNumber === undefined) {
		delete p.jerseyNumber;
	} else {
		p.jerseyNumber = jerseyNumber;
	}
};

// In a synced league, a signing off the free agency board also has a line in
// that day's board results saying who won him, on what roll. Undone, the
// signing never happened, so that line goes too.
const forgetBoardResult = async (event: SigningEvent) => {
	const contract = event.contract!;
	const pid = event.pids[0];
	const tid = event.tids[0];
	const isThisSigning = (item: FaDayResultItem) => {
		if (item.type === "contest") {
			return (
				item.pid === pid &&
				item.winnerTid === tid &&
				item.amount === contract.amount &&
				item.exp === contract.exp
			);
		}
		if (item.type === "unopposed") {
			return (
				item.pid === pid &&
				item.tid === tid &&
				item.amount === contract.amount &&
				item.exp === contract.exp
			);
		}
		return false;
	};

	// Results are read on demand rather than cached, so older days are only on
	// disk. The cache's copy of a day wins, being newer.
	const rows = new Map<string, FaDayResults>();
	try {
		const onDisk: FaDayResults[] =
			(await (idb.league as any)?.getAll("faDayResults")) ?? [];
		for (const row of onDisk) {
			rows.set(row.key, row);
		}
	} catch {
		// Nothing on disk to read.
	}
	for (const row of await idb.cache.faDayResults.getAll()) {
		rows.set(row.key, row);
	}

	for (const row of rows.values()) {
		if (row.season !== event.season || !row.items.some(isThisSigning)) {
			continue;
		}
		await idb.cache.faDayResults.put({
			...row,
			items: row.items.filter((item) => !isThisSigning(item)),
		});
	}
};

const revertSigning = async (
	event: SigningEvent,
	revert: TransactionRevert,
	p: Player,
) => {
	const { before } = revert;
	const tid = event.tids[0];

	// Signed straight from free agency, he goes back to exactly how he was
	// there. An AI team re-signing its own player is the one signing of a man
	// who wasn't a free agent; undone, he's the free agent he'd have been if
	// the team had let him walk.
	const wasFreeAgent = before.tid === PLAYER.FREE_AGENT;

	// His asking contract is from the moment he signed. If free agency has
	// moved on since, he asks what the market says now, as a released player
	// does.
	const stale =
		event.season !== g.get("season") || revert.phase !== actualPhase();

	// The contract goes, as if never signed - including what was already paid
	// on it this season, which the team's books keep but his record doesn't
	const signed = getCurrentContract(p);
	p.contracts = p.contracts.filter((contract) => contract !== signed);

	p.tid = PLAYER.FREE_AGENT;
	p.contractDemand = askingFor(before.contract);
	p.numDaysFreeAgent = wasFreeAgent ? before.numDaysFreeAgent : 0;
	p.gamesUntilTradable = before.gamesUntilTradable;
	if (before.tradableOn === undefined) {
		delete p.tradableOn;
	} else {
		p.tradableOn = before.tradableOn;
	}
	p.ptModifier = wasFreeAgent ? before.ptModifier : 1;
	restoreJerseyNumber(p, before.jerseyNumber);
	p.numPlayersTradedAwayNormalized =
		await getNumPlayersTradedAwayNormalizedAll();
	if (p.transactions) {
		p.transactions = transactionsWithout(p, event.eid);
	}
	await idb.cache.players.put(p);

	// Re-signing talks the signing closed reopen, while the re-signing period
	// they belong to is still on.
	if (
		revert.negotiationTid !== undefined &&
		!stale &&
		actualPhase() === PHASE.RESIGN_PLAYERS
	) {
		await idb.cache.negotiations.put({
			pid: p.pid,
			tid: revert.negotiationTid,
			resigning: true,
		});
	}

	if (revert.phase === PHASE.FREE_AGENCY) {
		await forgetBoardResult(event);
	}

	await sortRoster(tid);

	if (stale || !wasFreeAgent) {
		await freeAgents.normalizeContractDemands({
			type: "dummyExpiringContracts",
			pids: [p.pid],
		});
	}
};

const revertRelease = async (
	tid: number,
	revert: TransactionRevert,
	p: Player,
) => {
	const { before } = revert;

	// His old contract again: the one the release ended, no longer owed by a
	// team that let him go. A drafted player's release dropped his contract
	// instead, since nobody paid it, so that one comes back. (A release logged
	// before contracts were kept this way only remembers its terms.)
	const last = p.contracts.at(-1);
	if (
		last &&
		getContractExp(last) === before.contract.exp &&
		(last.endedEarly === undefined ||
			last.endedEarly.tid === undefined ||
			last.endedEarly.tid === tid)
	) {
		delete last.endedEarly;
	} else if (revert.droppedContract) {
		p.contracts.push(helpers.deepCopy(revert.droppedContract));
	} else {
		const { amount, exp, rookie } = before.contract;
		p.contracts.push(
			createContract({
				contract: { amount, exp },
				type: rookie ? "rookie" : "unknown",
			}),
		);
	}
	updateOwedByTids(p);
	delete p.contractDemand;

	p.tid = tid;
	p.numDaysFreeAgent = before.numDaysFreeAgent;
	p.gamesUntilTradable = before.gamesUntilTradable;
	if (before.tradableOn === undefined) {
		delete p.tradableOn;
	} else {
		p.tradableOn = before.tradableOn;
	}
	p.ptModifier = before.ptModifier;
	p.yearsFreeAgent = before.yearsFreeAgent;
	delete p.numPlayersTradedAwayNormalized;
	restoreJerseyNumber(p, before.jerseyNumber);

	// His number may have gone to a teammate while he was away.
	if (g.get("phase") <= PHASE.PLAYOFFS) {
		const teamJerseyNumbers = await getTeammateJerseyNumbers(tid, [p.pid]);
		if (
			p.jerseyNumber === undefined ||
			teamJerseyNumbers.includes(p.jerseyNumber)
		) {
			player.setJerseyNumber(
				p,
				await player.genJerseyNumber(p, teamJerseyNumbers),
			);
		}
	}

	await idb.cache.players.put(p);

	if (await idb.cache.negotiations.get(p.pid)) {
		await idb.cache.negotiations.delete(p.pid);
	}

	await sortRoster(tid);
};

const revertDraftPick = async (revert: TransactionRevert, p: Player) => {
	const { before } = revert;
	const dp = revert.dp!;

	// The contract the pick signed him to, if it did, goes; a contract demand
	// the pick gave him is replaced. (In a fantasy draft, whoever was under one
	// has kept it.)
	if (revert.contract) {
		const signed = getCurrentContract(p);
		if (signed) {
			p.contracts = p.contracts.filter((contract) => contract !== signed);
		}
		p.contractDemand = askingFor(before.contract);
	}

	p.tid = before.tid;
	p.draft = helpers.deepCopy(before.draft!);
	p.numDaysFreeAgent = before.numDaysFreeAgent;
	p.gamesUntilTradable = before.gamesUntilTradable;
	if (before.tradableOn === undefined) {
		delete p.tradableOn;
	} else {
		p.tradableOn = before.tradableOn;
	}
	p.ptModifier = before.ptModifier;
	p.yearsFreeAgent = before.yearsFreeAgent;
	restoreJerseyNumber(p, before.jerseyNumber);
	p.transactions = (p.transactions ?? []).slice(0, revert.numTransactions);
	await idb.cache.players.put(p);

	// The pick comes back exactly as it was spent, so its team is on the clock
	// with it again.
	await idb.cache.draftPicks.put(helpers.deepCopy(dp));

	await sortRoster(dp.tid);
};

// Undo the signing, release or draft pick behind an event, God Mode only,
// leaving no trace it ever happened. Returns an error message, or undefined on
// success.
//
// Every move records how the player stood before it on its event (see
// TransactionRevert), and undoing it puts that back rather than running some
// opposite move on top: a revert is not a release, or a signing, or a pick of
// its own, with the money, log lines and roster churn those would bring.
//
//   - A signing: he's a free agent again, asking what he asked, with the
//     contract's salary rows, its transaction entry and any re-signing talks
//     it closed all back as they were.
//   - A release: he's back on the team under his old contract, and the dead
//     money it booked comes off that team's books.
//   - A draft pick: he's back in the draft pool and the pick is back on the
//     board with its team on the clock - so only during that draft.
//
// The event itself is deleted, and in a synced league the delete has to carry
// the event's content, since event ids differ between devices (see
// revertTrade, which this mirrors).
//
// What a revert leaves alone is what already happened: games he played,
// salary already paid for them, other moves made around him in the meantime.
const revertTransaction = async (eid: number): Promise<string | undefined> => {
	if (!g.get("godMode")) {
		return "God Mode is required to revert a move.";
	}

	return revertMove(eid);
};

// The revert itself, without the God Mode check: also what the Undo button
// shown right after a release runs.
export const revertMove = async (eid: number): Promise<string | undefined> => {
	const event = await idb.merged.events.get(eid);
	if (!event) {
		return "Move not found.";
	}

	const plan = await planTransactionRevert(event);
	if ("error" in plan) {
		return plan.error;
	}
	const { p, revert } = plan;
	await undoMove(event, revert, p);
};

const undoMove = async (
	event: EventBBGM,
	revert: TransactionRevert,
	p: Player,
) => {
	if (event.type === "release") {
		await revertRelease(event.tids![0]!, revert, p);
	} else if (event.type === "draft") {
		await revertDraftPick(revert, p);
	} else if (event.type === "freeAgent" || event.type === "reSigned") {
		await revertSigning(event, revert, p);
	}

	const { eid } = event;
	await idb.cache.events.delete(eid);
	// The event may live only on disk (the cache holds recent seasons), in
	// which case the delete above recorded no snapshot and would stay local.
	// Re-record it with the row we already loaded, so the content-matched
	// delete reaches every device whatever the cache held.
	changeTracker.record("events", eid, "delete", event);

	await toUI("realtimeUpdate", [["playerMovement"]]);
	await recomputeLocalUITeamOvrs();
	if (event.type === "draft") {
		await updatePlayMenu();
	}
};

// The last pick of the draft that is on, a fantasy draft too.
const lastPick = async () => {
	const phase = g.get("phase");
	const season = g.get("season");
	return maxBy(
		(await idb.cache.events.getAll()).filter(
			(event) =>
				event.type === "draft" &&
				event.season === season &&
				event.revert?.phase === phase,
		),
		"eid",
	);
};
export const lastPickPid = async () => (await lastPick())?.pids?.[0];

// It taken back by whoever runs the draft in a league with a server of its own
// (sync/draftNight.ts): its team is on the clock with it again. `pid`: only if
// it's still his.
export const revertLastPick = async (
	pid: number | undefined,
): Promise<string | undefined> => {
	const phase = g.get("phase");
	const event = await lastPick();
	if (pid !== undefined && event?.pids?.[0] !== pid) {
		return "That isn't the last pick any more.";
	}
	if (!event) {
		return "There's no pick to take back.";
	}
	if (phase !== PHASE.FANTASY_DRAFT) {
		return revertMove(event.eid);
	}
	const { revert } = event as { revert?: TransactionRevert };
	const p = await idb.cache.players.get(event.pids![0]!);
	if (
		!p ||
		!revert?.dp ||
		p.tid !== revert.dp.tid ||
		(p.transactions ?? []).length !== revert.numTransactions + 1 ||
		(await idb.cache.draftPicks.get(revert.dp.dpid))
	) {
		return "That pick can't be taken back any more.";
	}
	await undoMove(event, revert, p);
	local.fantasyDraftResults = local.fantasyDraftResults.filter(
		({ pid }) => pid !== p.pid,
	);
};

export default revertTransaction;
