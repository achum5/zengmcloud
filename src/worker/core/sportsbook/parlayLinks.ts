import {
	factor,
	normalQuantile,
	parlayGroups,
	type ParlayLinks,
} from "../../../common/sameGameParlay.ts";
import { marketGid } from "../../../common/sportsbook.ts";
import type { SportsbookMarket } from "../../../common/types.ts";
import { COMBINED_PROPS, combinedSamples, playedOut } from "./getGameProps.ts";
import { liveGamesNow, onLiveGameOver } from "./liveGames.ts";
import { livePropsNow } from "./liveProps.ts";
import type { SimmedGame, SimmedPlayer } from "./simGameOutcomes.ts";

// HOW A PARLAY'S PICKS FROM ONE GAME GO TOGETHER, read off the simulated games
// its props are priced from (simGameOutcomes.ts): one simulated game has every
// man's line, both teams' and the score, so a star's points and his team
// covering, or two men who share the rebounds, go together here as much as the
// engine makes them. common/sameGameParlay.ts turns it into a price.

// The number in the box score a pick is on, in every simulated game, and which
// way it has to go.
type Reading = {
	// The same for two picks on the same number (a team to win and to cover).
	key: string;
	samples: number[];
	// 1: the higher the better for the pick.
	way: 1 | -1;
};

// His nth best of the five a double-double counts: he has one when the second
// best is 10, a triple-double when the third is.
const nthBest = ({ samples }: SimmedPlayer, n: number) => {
	const { ast, blk, pts, stl, trb } = samples;
	return pts.map(
		(_, i) =>
			[pts[i]!, trb[i]!, ast[i]!, stl[i]!, blk[i]!].sort((a, b) => b - a)[
				n - 1
			]!,
	);
};

const readingOf = (
	market: SportsbookMarket,
	{ overtimeSamples, teams }: SimmedGame,
): Reading | undefined => {
	const [home, away] = teams;
	const ou = (side: "over" | "under") => (side === "over" ? 1 : -1);
	const playerOf = (pid: number) =>
		[...home.players, ...away.players].find((p) => p.pid === pid);
	switch (market.type) {
		case "gameMoneyline":
		case "gameSpread":
			return {
				key: "margin",
				samples: home.samples.pts.map((x, i) => x - away.samples.pts[i]!),
				way: market.pickTid === home.tid ? 1 : -1,
			};
		case "gameTotal":
			return {
				key: "total",
				samples: home.samples.pts.map((x, i) => x + away.samples.pts[i]!),
				way: ou(market.side),
			};
		case "teamGameProp": {
			const t = market.tid === home.tid ? home : away;
			return {
				key: `t${market.tid}-${market.stat}`,
				samples: t.samples[market.stat],
				way: ou(market.side),
			};
		}
		case "playerProp": {
			const p = playerOf(market.pid);
			if (!p) {
				return undefined;
			}
			const { stat } = market;
			return {
				key: `p${market.pid}-${stat}`,
				samples:
					stat === "pra" || stat === "pr" || stat === "pa"
						? combinedSamples(p, COMBINED_PROPS[stat]!)
						: p.samples[stat],
				way: ou(market.side),
			};
		}
		case "playerMilestone": {
			const p = playerOf(market.pid);
			return (
				p && {
					key: `p${market.pid}-${market.milestone}`,
					samples: nthBest(p, market.milestone === "dd" ? 2 : 3),
					way: 1,
				}
			);
		}
		case "gameProp":
			return { key: "overtime", samples: overtimeSamples, way: 1 };
		default:
			return undefined;
	}
};

const density = (z: number) =>
	Number.isFinite(z) ? Math.exp(-0.5 * z * z) / Math.sqrt(2 * Math.PI) : 0;

// A number's simulated games as places on the normal curve. Games level with
// each other (blocks are 0, 1 or 2) share the middle of the stretch of curve
// they cover between them.
const normalScores = (samples: number[]) => {
	const n = samples.length;
	const order = samples
		.map((_, i) => i)
		.sort((a, b) => samples[a]! - samples[b]!);
	const scores = Array<number>(n).fill(0);
	let spread = 0;
	for (let from = 0; from < n;) {
		let to = from + 1;
		while (to < n && samples[order[to]!] === samples[order[from]!]) {
			to += 1;
		}
		const score =
			((density(normalQuantile(from / n)) - density(normalQuantile(to / n))) *
				n) /
			(to - from);
		for (let i = from; i < to; i++) {
			scores[order[i]!] = score;
		}
		spread += (score * score * (to - from)) / n;
		from = to;
	}
	return { scores, spread };
};

// The correlation of the two behind their curves. (Levels hide some of it:
// dividing by how much of each curve its levels still show gives it back.) A few
// hundred games show a little of one between any two numbers, there or not: that
// much is taken off, so two that have nothing to do with each other come out at
// 0 and just multiply.
const correlation = (
	a: ReturnType<typeof normalScores>,
	b: ReturnType<typeof normalScores>,
) => {
	if (a.spread < 1e-6 || b.spread < 1e-6) {
		return 0;
	}
	let total = 0;
	for (const [i, x] of a.scores.entries()) {
		total += x * b.scores[i]!;
	}
	const n = a.scores.length;
	const shown = a.spread * b.spread;
	const r = total / n / shown;
	const chance = 1 / (n * shown);
	const real = r * Math.max(0, 1 - chance / (r * r || 1));
	return Math.min(0.995, Math.max(-0.995, real));
};

const round = (x: number) => Math.round(x * 1e4) / 1e4;

// How these picks on one game go together: by the pick, a lower triangle.
export const linksIn = (
	markets: SportsbookMarket[],
	game: SimmedGame,
): ParlayLinks | undefined => {
	const readings: Reading[] = [];
	for (const market of markets) {
		const reading = readingOf(market, game);
		if (!reading) {
			return undefined;
		}
		readings.push(reading);
	}

	// Between the numbers first, each once, so two picks on one number go
	// together exactly.
	const keys = [...new Set(readings.map(({ key }) => key))];
	const curves = keys.map((key) =>
		normalScores(readings.find((r) => r.key === key)!.samples),
	);
	const between = curves.map((a, i) =>
		curves.slice(0, i).map((b) => correlation(a, b)),
	);
	// (Measured one pair at a time, they can come out as no set of numbers could
	// all go together: eased till they do.)
	let ease = 1;
	while (ease > 0 && !factor(keys.length, (i, j) => between[i]![j]! * ease)) {
		ease = Math.max(0, ease - 0.02);
	}

	return readings.map((a, i) =>
		readings.slice(0, i).map((b) => {
			const x = keys.indexOf(a.key);
			const y = keys.indexOf(b.key);
			const r = x === y ? 1 : between[Math.max(x, y)]![Math.min(x, y)]! * ease;
			return round(r * a.way * b.way);
		}),
	);
};

// A live game is played out again every few seconds, and a price is a moment
// old when it's tapped: the last ones links were read off are kept, and a
// parlay goes in on any of them. (How likely each leg is is asked again when
// it does, see checkLiveBet: how they go together hardly moves.)
const KEEPS = 2;
const quoted = new Map<number, SimmedGame[]>();
onLiveGameOver((gid) => {
	quoted.delete(gid);
});

const simsOf = async (gid: number, quoting: boolean): Promise<SimmedGame[]> => {
	const game = (await liveGamesNow()).find((one) => one.gid === gid);
	if (!game) {
		// (A game to come plays out the same till something changes.)
		const out = await playedOut(gid);
		return out ? [out.simmed] : [];
	}
	const kept = quoted.get(gid) ?? [];
	if (!quoting) {
		return kept;
	}
	const simmed = (await livePropsNow(game))?.simmed;
	if (!simmed) {
		return kept;
	}
	const now = [simmed, ...kept.filter((was) => was !== simmed)].slice(0, KEEPS);
	quoted.set(gid, now);
	return now;
};

const sameGames = (markets: SportsbookMarket[]) =>
	parlayGroups(markets.map((m) => ({ gid: marketGid(m) })))
		.filter((group) => group.length > 1)
		.map((group) => ({
			gid: marketGid(markets[group[0]!]!)!,
			group,
			picks: group.map((i) => markets[i]!),
		}));

// The links to price a parlay with. undefined: its picks can't be priced
// together for now.
export const quoteParlayLinks = async (
	markets: SportsbookMarket[],
): Promise<ParlayLinks | undefined> => {
	const links: ParlayLinks = markets.map((_, i) => Array<number>(i).fill(0));
	for (const { gid, group, picks } of sameGames(markets)) {
		const [game] = await simsOf(gid, true);
		const within = game && linksIn(picks, game);
		if (!within) {
			return undefined;
		}
		for (const [a, i] of group.entries()) {
			for (const [b, j] of group.slice(0, a).entries()) {
				links[i]![j] = within[a]![b]!;
			}
		}
	}
	return links;
};

// Whether these are links the book gave for these picks.
export const parlayLinksStand = async (
	markets: SportsbookMarket[],
	links: ParlayLinks | undefined,
): Promise<boolean> => {
	for (const { gid, group, picks } of sameGames(markets)) {
		const games = await simsOf(gid, false);
		const stands = games.some((game) =>
			linksIn(picks, game)?.every((row, a) =>
				row.every((r, b) => r === links?.[group[a]!]?.[group[b]!]),
			),
		);
		if (!stands) {
			return false;
		}
	}
	return true;
};
