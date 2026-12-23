// The Sportsbook's tabs. Each is its own route, so the back button and a reload
// land on the tab you were reading instead of resetting to Games. Shared so the
// route validator and the tab bar can never disagree about what exists.
export const SPORTSBOOK_TABS = [
	"games",
	"series",
	"futures",
	"awards",
	"mybets",
	"leaguebets",
] as const;

export type SportsbookTab = (typeof SPORTSBOOK_TABS)[number];

import type { SportsbookMarket } from "./types.ts";
import { picksConflict } from "./sameGameParlay.ts";
import { sameSeries } from "./seriesBets.ts";

// Shared play-money sportsbook helpers, used by the worker odds engine and the
// UI. This is a purely-for-fun side feature with its own virtual "$" currency,
// completely separate from the real game economy.

// Virtual $ granted to every team each preseason (rolls over year to year).
export const SPORTSBOOK_PRESEASON_GRANT = 1_000_000;

// House edge baked into displayed odds, so a market's implied probabilities sum
// to a bit over 100% like a real book (the "vig"/"juice"). Applied by inflating
// each outcome's probability before converting to a price. This is the base rate
// for per-game lines.
export const SPORTSBOOK_VIG = 0.045;

// A heavier hold on FUTURES and AWARD bets. They resolve far in the future and
// were too easy to grind a profit on, so they carry a bigger house edge than the
// per-game lines.
export const SPORTSBOOK_FUTURES_VIG = 0.12;

// The longest price the book will offer on ANY bet: +30000 (300-to-1). Genuine
// longshots that would otherwise show +49900 are capped here so no single bet
// pays an absurd multiple. Favorites are NOT capped - a heavy favorite should
// read like one (e.g. -3000).
export const SPORTSBOOK_MAX_AMERICAN = 30000;

// Clamp a probability away from 0/1 so odds stay finite. The floor is deep
// (0.2%) so genuine long shots differentiate (+2000 vs +20000) instead of
// every non-favorite pancaking into one max price.
// The ceiling is deep too, for the same reason at the other end: at 0.99 a
// favourite past about 95% priced at the clamp with its hold shrinking to
// nothing, and past 99% the -9900 it was offered was a winning bet.
const clampProb = (p: number): number => Math.min(0.999, Math.max(0.002, p));

// Convert a true win probability to American odds, with the house vig applied.
// Favorites come out negative (e.g. -150), underdogs positive (e.g. +130).
// `opts.vig` overrides the base per-game vig (futures/awards pass a heavier one);
// `opts.maxAmerican` caps the longest underdog price offered.
// Favorite-longshot bias: real books hold far more on longshots than on
// favorites. A flat multiplicative vig cannot shorten a 2% shot at all - 2%
// times 1.12 is still 2%, still 40-1 - which is how the back half of every
// award race became close to free money. This adds hold that grows as the
// probability falls, steeply enough to matter in the tail and gently enough to
// leave a favorite's price about where it was.
export const longshotVig = (probTrue: number, baseVig: number): number =>
	baseVig + 1.5 * (1 - Math.min(1, Math.max(0, probTrue))) ** 4;

// Tail hold for the season-long futures boards. In the far tail the book's
// probability is an estimate with real relative error, and the +30000 cap
// still pays 300-1 - so the tail is exactly where a small absolute miss
// becomes a large edge. This charges for that: negligible on favorites (a 30%
// shot pays under 1% extra), real in the tail (a 1% shot prices like 1.45%).
// Gentler than longshotVig above, which is shaped for 20-candidate award
// fields rather than 30-team futures boards.
export const futuresTailVig = (probTrue: number, baseVig: number): number =>
	baseVig + 0.5 * (1 - Math.min(1, Math.max(0, probTrue))) ** 12;

export const probToAmerican = (
	probTrue: number,
	opts?: { vig?: number; maxAmerican?: number },
): number => {
	const vig = opts?.vig ?? SPORTSBOOK_VIG;
	const p = clampProb(probTrue * (1 + vig));
	const pClamped = Math.min(0.999, p);
	const american =
		pClamped >= 0.5
			? -(pClamped / (1 - pClamped)) * 100
			: ((1 - pClamped) / pClamped) * 100;
	// Round to the nearest 5 for a clean, book-like look.
	let rounded = Math.round(american / 5) * 5;
	// Keep favorites <= -100 and underdogs >= +100 after rounding.
	if (rounded > -100 && rounded < 100) {
		rounded = american <= 0 ? -100 : 100;
	}
	// Cap the longest underdog price (positive odds only; favorites stay as-is).
	const maxA = opts?.maxAmerican;
	if (maxA !== undefined && rounded > maxA) {
		rounded = maxA;
	}
	return rounded;
};

// A futures or award price: the hold applied to the ODDS of an outcome
// (p / (1 - p)), not to its probability. Multiplying the probability by 1.12
// is fine for a longshot (2% becomes 2.24%) but runs out of room on a
// favourite: 88% became 98.6%, past the -9000 at which a market is pulled as
// decided - so an 88% Finals favourite took the whole title market down with
// it, an 89% MVP leader his whole race, and every big favourite still up was
// priced like a lock (85% at -2000, where a book hangs about -650). On the
// odds the same hold moves a longshot exactly as before - for a small p the
// odds and the probability are the same thing - and leaves a favourite a
// price it can be bet at: 88% goes up at -820 and 95% at -2100.
export const probToAmericanOnOdds = (
	probTrue: number,
	opts: { vig: number; maxAmerican?: number },
): number => {
	const p = Math.min(1, Math.max(0, probTrue));
	const r = 1 + opts.vig;
	const held = (p * r) / (1 - p + p * r);
	return probToAmerican(held, { vig: 0, maxAmerican: opts.maxAmerican });
};

// American odds → decimal multiplier (total return per $1 staked, incl. stake).
export const americanToDecimal = (american: number): number => {
	if (american === 0) {
		return 1;
	}
	return american > 0 ? american / 100 + 1 : 100 / -american + 1;
};

// Decimal multiplier → American odds, rounded book-like to the nearest 5. Used
// to show a parlay's price.
export const decimalToAmerican = (decimal: number): number => {
	if (decimal <= 1) {
		return 0;
	}
	const american = decimal >= 2 ? (decimal - 1) * 100 : -100 / (decimal - 1);
	const rounded = Math.round(american / 5) * 5;
	if (rounded > -100 && rounded < 100) {
		return american <= 0 ? -100 : 100;
	}
	return rounded;
};

// American odds → the true(ish) implied probability, i.e. WITHOUT stripping the
// vig back out. Handy for display ("implied 62%").
export const americanToImpliedProb = (american: number): number => {
	if (american === 0) {
		return 1;
	}
	return american > 0 ? 100 / (american + 100) : -american / (-american + 100);
};

// Format American odds for display: "+130", "-150", "EVEN".
export const formatAmerican = (american: number): string => {
	if (american === 0) {
		return "EVEN";
	}
	return american > 0 ? `+${american}` : `${american}`;
};

// The game a market is about, or undefined for a futures/award market (which
// has no single game and so no box score to link to). A series has one once
// it's graded: the game that decided it.
export const marketGid = (market: SportsbookMarket): number | undefined => {
	switch (market.type) {
		case "gameMoneyline":
		case "gameSpread":
		case "gameTotal":
		case "playerProp":
		case "playerMilestone":
		case "teamGameProp":
		case "gameProp":
			return market.gid;
		case "series":
			return market.decidedGid;
		default:
			return undefined;
	}
};

// Reject parlays whose legs contradict each other (you'd be guaranteed to lose
// at least one leg no matter what happens, so it's never a real parlay). Picks
// from one game are otherwise welcome together: they're priced as linked (see
// sameGameParlay.ts). Futures and awards that lean on each other still aren't,
// as at a real book: a team's title and its conference, a player's MVP and his
// All-League spot, are paid at the product of their prices, which is only fair
// for legs that have nothing to do with each other. Returns a user-facing
// reason for the first conflict found, or undefined if the legs are a parlay.
export const parlayConflict = (
	markets: SportsbookMarket[],
	opts?: {
		// How many players make the All-Star team this season (both rosters), so
		// parlaying more than that many "makes the All-Star team" legs is caught as
		// impossible. Omitted (e.g. on a page with no futures) = don't cap it here.
		allStarRosterSize?: number;
		// Players on the All-Rookie team(s) - 5 a team. Omitted: one team.
		allRookieSpots?: number;
		// What each pick is called, to say which ones conflict.
		names?: string[];
	},
): string | undefined => {
	// Exact duplicate legs.
	const seen = new Set<string>();
	for (const m of markets) {
		const k = JSON.stringify(m);
		if (seen.has(k)) {
			return "You can't put the same pick in a parlay twice.";
		}
		seen.add(k);
	}

	// --- Futures / awards: mutually-exclusive outcomes ---------------------
	// Single-winner markets: only one team/player can actually win, so two
	// different picks for the same title can never both hit.
	const countByKey = (keyOf: (m: SportsbookMarket) => string | undefined) => {
		const counts = new Map<string, number>();
		for (const m of markets) {
			const k = keyOf(m);
			if (k !== undefined) {
				counts.set(k, (counts.get(k) ?? 0) + 1);
			}
		}
		return counts;
	};

	const anyOver = (
		counts: Map<string, number>,
		cap: number,
		message: string,
	) => {
		for (const n of counts.values()) {
			if (n > cap) {
				return message;
			}
		}
		return undefined;
	};

	// Exactly one champion / conference winner / division winner / award winner.
	const single: [Map<string, number>, string][] = [
		[
			countByKey((m) => (m.type === "champion" ? `${m.season}` : undefined)),
			"A parlay can't back two different teams to win the title.",
		],
		[
			countByKey((m) =>
				m.type === "conf" ? `${m.season}:${m.cid}` : undefined,
			),
			"A parlay can't back two different teams to win the same conference.",
		],
		[
			countByKey((m) =>
				m.type === "div" ? `${m.season}:${m.did}` : undefined,
			),
			"A parlay can't back two different teams to win the same division.",
		],
		[
			countByKey((m) =>
				m.type === "award" ? `${m.season}:${m.award}` : undefined,
			),
			"A parlay can't back two different players to win the same award.",
		],
	];
	for (const [counts, message] of single) {
		const conflict = anyOver(counts, 1, message);
		if (conflict) {
			return conflict;
		}
	}

	// Over and under of the same team's win total.
	const winTotalSides = new Map<string, Set<string>>();
	for (const m of markets) {
		if (m.type === "winTotal") {
			const k = `${m.season}:${m.pickTid}`;
			const set = winTotalSides.get(k) ?? new Set();
			set.add(m.side);
			winTotalSides.set(k, set);
		}
	}
	for (const set of winTotalSides.values()) {
		if (set.size > 1) {
			return "A parlay can't take over and under on the same team's win total.";
		}
	}

	// Award TEAMS have a fixed number of spots, so you can't parlay more players
	// making one than actually fit (e.g. 6 different players all making the
	// 5-man All-League First Team is impossible).
	const teamCap = (
		m: SportsbookMarket,
	): { key: string; cap: number } | undefined => {
		if (m.type === "allLeagueTeam") {
			return { key: `all-league:${m.season}:${m.tier}`, cap: 5 };
		}
		if (m.type === "allDefensiveTeam") {
			return { key: `all-defensive:${m.season}:${m.tier}`, cap: 5 };
		}
		if (m.type === "allRookieTeam") {
			return { key: `all-rookie:${m.season}`, cap: opts?.allRookieSpots ?? 5 };
		}
		if (m.type === "allStarTeam") {
			return {
				key: `all-star:${m.season}`,
				cap: opts?.allStarRosterSize ?? Number.POSITIVE_INFINITY,
			};
		}
		return undefined;
	};
	const teamCounts = new Map<string, { n: number; cap: number }>();
	for (const m of markets) {
		const tc = teamCap(m);
		if (tc) {
			const cur = teamCounts.get(tc.key) ?? { n: 0, cap: tc.cap };
			cur.n += 1;
			teamCounts.set(tc.key, cur);
		}
	}
	const finalFours = countByKey((m) =>
		m.type === "finalFour" ? `${m.season}` : undefined,
	);
	const finalFourConflict = anyOver(
		finalFours,
		4,
		"A parlay can't back more than 4 teams to make the Final Four.",
	);
	if (finalFourConflict) {
		return finalFourConflict;
	}
	for (const { n, cap } of teamCounts.values()) {
		if (n > cap) {
			return `A parlay can't have more than ${cap} players making the same team — only ${cap} spots exist.`;
		}
	}

	// A series: how it ends, who wins it and its next game are one story.
	const series = markets.filter((m) => m.type === "series");
	for (const [i, one] of series.entries()) {
		if (series.slice(0, i).some(({ tids }) => sameSeries(tids, one.tids))) {
			return "A parlay can only have one pick per series.";
		}
		if (
			one.nextGid !== undefined &&
			markets.some((m) => "gid" in m && m.gid === one.nextGid)
		) {
			return "A parlay can't have a series and a game in it.";
		}
		if (
			markets.some(
				(m) =>
					(m.type === "champion" || m.type === "conf") &&
					one.tids.includes(m.pickTid),
			)
		) {
			return "A parlay can't have a team's series and its title odds.";
		}
	}

	// Legs that lean on each other (see above).
	const teamFutures = countByKey((m) =>
		m.type === "champion" ||
		m.type === "finalFour" ||
		m.type === "conf" ||
		m.type === "div" ||
		m.type === "winTotal"
			? `${m.season}:${m.pickTid}`
			: undefined,
	);
	if (
		anyOver(teamFutures, 1, "A parlay can only have one futures pick per team.")
	) {
		return "A parlay can only have one futures pick per team.";
	}
	const playerAwards = countByKey((m) =>
		m.type === "award" ||
		m.type === "allLeagueTeam" ||
		m.type === "allDefensiveTeam" ||
		m.type === "allRookieTeam" ||
		m.type === "allStarTeam"
			? `${m.season}:${m.pid}`
			: undefined,
	);
	if (
		anyOver(
			playerAwards,
			1,
			"A parlay can only have one award pick per player.",
		)
	) {
		return "A parlay can only have one award pick per player.";
	}

	// Everything else only conflicts within a single game.
	const conflict = picksConflict(markets);
	if (conflict) {
		const names = conflict.map((i) => opts?.names?.[i] ?? "");
		if (names.includes("")) {
			return "Those picks can't all win.";
		}
		return `${names.slice(0, -1).join(", ")} and ${names.at(-1)} can't ${
			names.length === 2 ? "both" : "all"
		} win.`;
	}

	return undefined;
};

// Full virtual-$ amount with separators: 1500000 → "$1,500,000".
export const formatSportsbookMoneyFull = (amount: number): string =>
	`${amount < 0 ? "-" : ""}$${Math.round(Math.abs(amount)).toLocaleString()}`;

// Format a virtual-$ amount compactly: 1500000 → "$1.5M", 12500 → "$12.5K".
export const formatSportsbookMoney = (amount: number): string => {
	const sign = amount < 0 ? "-" : "";
	const abs = Math.abs(amount);
	if (abs >= 1_000_000) {
		return `${sign}$${(abs / 1_000_000).toLocaleString(undefined, { maximumFractionDigits: 2 })}M`;
	}
	if (abs >= 1_000) {
		return `${sign}$${(abs / 1_000).toLocaleString(undefined, { maximumFractionDigits: 1 })}K`;
	}
	return `${sign}$${Math.round(abs).toLocaleString()}`;
};
