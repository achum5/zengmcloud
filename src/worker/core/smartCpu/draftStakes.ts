import type { DraftPick } from "../../../common/types.ts";
import { g } from "../../util/index.ts";
import { currentOutlook } from "../realisticFrontOffice/market.ts";
import {
	lotteryFor,
	type LeagueOutlook,
} from "../realisticFrontOffice/outlook.ts";
import type { SmartView } from "./worth.ts";
import { viewFor } from "./signing.ts";

// WHAT THIS SEASON'S RECORD DOES TO THE DRAFT, for what a regular-season win
// is worth (winWorth.ts): each first of this season's draft a team holds,
// worth to it by where the pick's own team goes into the draft - every place
// through the game's lottery as the team reads it (outlook.lotteryFor: the
// lottery's odds, a COLA team's points, a tiered team's bonus) onto the
// picks it lands on, each priced as the GM prices a pick there (its franchise
// value with it, the class's prospects where the class is known). A win that
// moves a bad team's own pick down a tier costs it what that pick loses; a
// team holding a rival's pick gains when the rival loses.

export const draftStakeSettings = {
	on: true,
	// For a version-against-version run: only these teams count the draft.
	teams: undefined as Set<number> | undefined,
};

export const draftStakesOn = (tid: number) =>
	draftStakeSettings.on &&
	(!draftStakeSettings.teams || draftStakeSettings.teams.has(tid));

export type DraftStake = {
	// The pick's own team, whose place in the draft order moves it.
	originalTid: number;
	// Its worth to the team holding it (titles), from each place its team
	// goes into the draft in, the worst first.
	worth: Float64Array;
};

// Picks in the round it is priced at, the rest in between: the top of the
// draft closely, where the lottery is.
const PRICED_AT = [0, 2, 4, 6, 7, 9, 12, 14, 17, 21, 25, 29];

// Each team's stakes kept while it holds the same players and picks: by
// outlook. Priced on the market's view of the league (its teams' own values
// already worked out there): a pick of its own moved to another place is
// still one it holds, so nothing it would decide on an incoming one is.
const kept = new WeakMap<
	LeagueOutlook,
	Map<number, { sig: string; stakes: DraftStake[] }>
>();

const stakesOf = (
	view: SmartView,
	tid: number,
	h: { players: { pid: number }[]; picks: DraftPick[] },
	firsts: DraftPick[],
): DraftStake[] => {
	const outlook = view.outlook;
	const n = outlook.numTeams;
	const out: DraftStake[] = [];
	for (const dp of firsts) {
		const at = PRICED_AT.filter((j) => j < n);
		if (at.at(-1) !== n - 1) {
			at.push(n - 1);
		}
		const priced = at.map((j) =>
			view.value(
				tid,
				view.swappedFrom(
					h as any,
					{ players: [], picks: [dp] },
					{ players: [], picks: [{ ...dp, pick: j + 1 }] },
				),
			),
		);
		// Every pick, in between the ones priced.
		const byPick = new Float64Array(n);
		let s = 0;
		for (let j = 0; j < n; j++) {
			while (s + 1 < at.length && at[s + 1]! <= j) {
				s += 1;
			}
			const lo = at[s]!;
			const hi = at[Math.min(at.length - 1, s + 1)]!;
			byPick[j] =
				hi === lo
					? priced[s]!
					: priced[s]! +
						((j - lo) / (hi - lo)) *
							(priced[Math.min(at.length - 1, s + 1)]! - priced[s]!);
		}
		const rows = lotteryFor(outlook, dp, tid).rows;
		const worth = new Float64Array(n);
		for (let k = 0; k < n; k++) {
			const row = rows?.[k];
			if (!row) {
				worth[k] = byPick[k]!;
				continue;
			}
			let v = 0;
			for (let j = 0; j < n; j++) {
				v += (row[j] ?? 0) * byPick[j]!;
			}
			worth[k] = v;
		}
		// Only its changes count: from its worst.
		let min = Infinity;
		for (const x of worth) {
			min = Math.min(min, x);
		}
		for (let k = 0; k < n; k++) {
			worth[k]! -= min;
		}
		out.push({ originalTid: dp.originalTid, worth });
	}
	return out;
};

// Each of these teams' stakes in this season's draft order, by team.
export const draftStakes = async (tids: readonly number[]) => {
	const out = new Map<number, DraftStake[]>();
	const wanted = tids.filter(draftStakesOn);
	if (wanted.length === 0) {
		return out;
	}
	const outlook = await currentOutlook();
	const view = viewFor(outlook);
	let entry = kept.get(outlook);
	if (!entry) {
		entry = new Map();
		kept.set(outlook, entry);
	}
	const season = g.get("season");
	for (const tid of wanted) {
		if (!outlook.teams.has(tid)) {
			continue;
		}
		const h = await view.holdingsOf(tid);
		const firsts = h.picks.filter(
			(dp) => dp.season === season && dp.round === 1 && dp.pick <= 0,
		);
		const sig = `${h.players
			.map((p) => p.pid)
			.sort((a, b) => a - b)
			.join(",")}|${firsts.map((dp) => dp.dpid).join(",")}`;
		let had = entry.get(tid);
		if (had?.sig !== sig) {
			had = { sig, stakes: stakesOf(view, tid, h, firsts) };
			entry.set(tid, had);
		}
		out.set(tid, had.stakes);
	}
	return out;
};
