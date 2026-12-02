import type { DraftPick, Player } from "../../../common/types.ts";
import { g, helpers } from "../../util/index.ts";
import { player } from "../index.ts";
import { idb } from "../../db/index.ts";
import { currentOutlook, loadTeam } from "./market.ts";
import {
	franchiseValue,
	teamStrengths,
	type LeagueOutlook,
} from "./outlook.ts";
import { contractOf } from "./contractOf.ts";
import { smartVanillaOn } from "./isOn.ts";
import {
	prepareSignings,
	smartSigningPrice,
	viewFor,
} from "../smartCpu/signing.ts";
import { timed } from "../smartCpu/clock.ts";
import { CUT_POOL, cheapestToCut } from "../smartCpu/worth.ts";
import { dumpBeforeCut, dumpNow } from "../smartCpu/dumpBeforeCut.ts";

// CUTS. A CPU team over the roster limit releases whoever it can best do
// without: the player whose release leaves its franchise worth the most - his
// salary still owed unless he was just drafted, his upside gone with him, and
// the floor's positions as they are left - with the smart CPU, of those it
// would owe least after this season (smartCpu/worth.ts cheapestToCut). Stock
// cuts the lowest value, salary and fit aside.

// What the team is worth without him.
const worthWithout = (
	outlook: LeagueOutlook,
	tid: number,
	players: readonly Player[],
	picks: Parameters<typeof teamStrengths>[3],
	p: Player,
	free: boolean,
) => {
	const view = free
		? outlook
		: {
				...outlook,
				deadMoney: new Map(outlook.deadMoney).set(tid, [
					...(outlook.deadMoney.get(tid) ?? []),
					contractOf(p),
				]),
			};
	return franchiseValue(
		view,
		teamStrengths(
			view,
			tid,
			players.filter((x) => x !== p),
			picks,
		),
		tid,
	);
};

const CUT_CANDIDATES = 8;

// Whom the team can best do without of these players, and what it is worth
// without him.
const bestCut = (
	outlook: LeagueOutlook,
	tid: number,
	players: readonly Player[],
	picks: Parameters<typeof teamStrengths>[3],
) => {
	const phase = g.get("phase");
	const season = g.get("season");
	let best: { p: Player; value: number; free: boolean } | undefined;
	// Only the least valuable few are worth trying: a good player's salary
	// is owed either way. Ties go to the lower pid, so every device in a
	// shared league cuts the same player.
	const tried = [...players]
		.sort((a, b) => a.value - b.value || a.pid - b.pid)
		.slice(0, CUT_CANDIDATES)
		.sort((a, b) => a.pid - b.pid);
	for (const p of tried) {
		const free = helpers.justDrafted(
			{ draft: p.draft, contract: contractOf(p) },
			phase,
			season,
		);
		const value = worthWithout(outlook, tid, players, picks, p, free);
		if (!best || value > best.value) {
			best = { p, value, free };
		}
	}
	return best;
};

// With the smart CPU: whom the team can best do without, by the GM's view
// (the same choice, its let-go decisions reused).
const smartCut = (
	outlook: LeagueOutlook,
	tid: number,
	keep: readonly number[] = [],
) => timed("cuts", () => smartCutNow(outlook, tid, keep));

const smartCutNow = async (
	outlook: LeagueOutlook,
	tid: number,
	keep: readonly number[],
): Promise<{ p: Player; free: boolean } | "traded" | undefined> => {
	const view = viewFor(outlook);
	const h = await view.holdingsOf(tid);
	const best = smartCutOf(view, tid, h, keep);
	if (!best) {
		return undefined;
	}
	// The player it would rather lose, what it owes aside: one it owes more
	// after this season it tries to trade first (smartCpu/dumpBeforeCut.ts).
	const rather = smartCutOf(view, tid, h, keep, false);
	if (rather && rather.p !== best.p) {
		const plan = await dumpBeforeCut(view, tid, rather.p, best.value);
		if (plan && (await dumpNow(view, tid, plan))) {
			return "traded";
		}
	}
	return { p: best.p, free: view.owedIfReleased(best.p).length === 0 };
};

// The cut a team makes from these holdings, and its franchise value after
// it (what it would owe him counted).
const smartCutOf = (
	view: ReturnType<typeof viewFor>,
	tid: number,
	h: { players: Player[]; picks: DraftPick[] },
	keep: readonly number[] = [],
	// Only of those it would owe least after this season (cheapestToCut).
	cheapest = true,
) => {
	let best: { p: Player; value: number } | undefined;
	const pool = h.players
		.filter((x) => !keep.includes(x.pid))
		.sort((a, b) => a.value - b.value || a.pid - b.pid)
		.slice(0, CUT_POOL);
	for (const p of (cheapest
		? cheapestToCut(pool, (x) => view.owedIfReleased(x))
		: pool
	).sort((a, b) => a.pid - b.pid)) {
		const value = view.value(
			tid,
			{ players: h.players.filter((x) => x !== p), picks: h.picks },
			view.owedIfReleased(p),
		);
		// Its strength counts its best ten, so two bench players can cost it
		// the same to lose: then the lesser player goes. Settled on database
		// order, a team cut a 56 and kept a 40 (the owner's league).
		if (
			!best ||
			value > best.value + CUT_TIE ||
			(value > best.value - CUT_TIE && p.value < best.p.value)
		) {
			best = { p, value };
		}
	}
	return best;
};

// Franchise values this close are a tie (titles).
const CUT_TIE = 1e-6;

// Releases this many of the team's players, and returns their pids. With
// the smart CPU, never those in `keep`.
export const frontOfficeCuts = async (
	players: readonly Player[],
	numToDrop: number,
	keep: readonly number[] = [],
) => {
	const tid = players[0]?.tid;
	if (tid === undefined || numToDrop <= 0) {
		return [];
	}
	const outlook = await currentOutlook();
	const released: number[] = [];
	if (smartVanillaOn()) {
		for (let k = 0; k < numToDrop; k++) {
			const best = await smartCut(outlook, tid, keep);
			if (!best) {
				break;
			}
			if (best === "traded") {
				continue;
			}
			// Released as the league has him now, not the copy the GM's view
			// read earlier (its injury or ratings may have changed since).
			const p = (await idb.cache.players.get(best.p.pid)) ?? best.p;
			await player.release(p, best.free);
			released.push(best.p.pid);
		}
		return released;
	}
	for (let k = 0; k < numToDrop; k++) {
		const t = await loadTeam(outlook, tid);
		const best = bestCut(outlook, tid, t.players, t.picks);
		if (!best) {
			break;
		}
		await player.release(best.p, best.free);
		released.push(best.p.pid);
	}
	return released;
};

// What a signing at a full roster must gain (titles) with the smart CPU:
// more than the model's own wobble when a player joins - his teammates'
// futures are re-read with him there, which moved a team's worth by about
// 0.0005 and made a player just signed the one to cut.
const SIGN_AT_LIMIT_MARGIN = 0.001;

// Whether a CPU team at the roster limit is better off signing him, on these
// terms, and releasing whoever it can then best do without - the cut it
// will make (frontOfficeCuts). The signing was priced cutting the least
// valuable player (afterCuts), and the whole team looked at again may cut
// another: without this, a team signed a player every day only to release
// him.
export const worthSigningAtLimit = async (tid: number, signed: Player) => {
	const outlook = await currentOutlook();
	if (smartVanillaOn()) {
		// The cut it will really make with him on the roster (frontOfficeCuts:
		// the same candidates, what it would owe counted) isn't him, and leaves
		// it better off than it is. Priced on the few least valuable (afterCuts),
		// a team signed a player every day of a season only to release him.
		const view = viewFor(outlook);
		const h = await view.holdingsOf(tid);
		const withHim = { players: [...h.players, signed], picks: h.picks };
		const cut = smartCutOf(view, tid, withHim);
		return (
			cut !== undefined &&
			cut.p !== signed &&
			cut.value > view.value(tid, h) + SIGN_AT_LIMIT_MARGIN
		);
	}
	const t = await loadTeam(outlook, tid);
	const best = bestCut(outlook, tid, [...t.players, signed], t.picks);
	return best !== undefined && best.p !== signed && best.value > t.value;
};

// In the offseason, whether a CPU team at or over the roster limit is better
// off signing him once both rosters are cut to the limit the way it will cut
// them (frontOfficeCuts, as the regular season opens), and he survives the
// cuts. Signed past the limit all summer, teams opened seasons with up to 27
// players and cut 434 on opening nights, owing about $900M (the owner's
// league under the smart CPU, 2024-30).
export const worthSigningOverLimit = async (tid: number, signed: Player) => {
	const view = viewFor(await currentOutlook());
	const h = await view.holdingsOf(tid);
	const trimmed = (start: { players: Player[]; picks: DraftPick[] }) => {
		let now = start;
		let dead: { amount: number; exp: number }[] = [];
		while (now.players.length > g.get("maxRosterSize")) {
			const cut = smartCutOf(view, tid, now);
			if (!cut) {
				break;
			}
			dead = [...dead, ...view.owedIfReleased(cut.p)];
			now = {
				players: now.players.filter((x) => x !== cut.p),
				picks: now.picks,
			};
		}
		return { kept: now.players, value: view.value(tid, now, dead) };
	};
	const without = trimmed(h);
	const withHim = trimmed({ players: [...h.players, signed], picks: h.picks });
	// No margin, unlike at a full roster in season: the team offered him what
	// it did because he was worth it, and with one an offer he took fell
	// through (3 of about 45 good free agents a run).
	return withHim.kept.includes(signed) && withHim.value > without.value;
};

// The free agents a team short of players chooses among, best first by value.
const FILL_CANDIDATES = 15;

// A CPU team under the roster minimum signs, one at a time, the minimum-salary
// free agent worth the most to it - a guard when it is short of guards - from
// `candidates`, best first by value; undefined if there are none.
export const frontOfficeFill = async (
	tid: number,
	candidates: readonly Player[],
) => {
	if (candidates.length === 0) {
		return undefined;
	}
	const outlook = await currentOutlook();
	if (smartVanillaOn()) {
		// The one worth most to it on what he asks, by the GM's worth.
		const tried = candidates.slice(0, FILL_CANDIDATES);
		await prepareSignings(outlook, tried);
		const h = viewFor(outlook).heldNow(tid);
		let best: { p: Player; gain: number } | undefined;
		for (const p of tried) {
			const { gain } = smartSigningPrice(
				outlook,
				{ tid, players: h.players, picks: h.picks },
				p,
				contractOf(p),
			);
			if (!best || gain > best.gain) {
				best = { p, gain };
			}
		}
		return best?.p;
	}
	const t = await loadTeam(outlook, tid);
	let best: { p: Player; value: number } | undefined;
	// The first few by value are enough to choose from.
	for (const p of candidates.slice(0, FILL_CANDIDATES)) {
		const signed = { ...p, tid } as Player;
		const value = franchiseValue(
			outlook,
			teamStrengths(outlook, tid, [...t.players, signed], t.picks),
			tid,
		);
		if (!best || value > best.value) {
			best = { p, value };
		}
	}
	return best?.p;
};
