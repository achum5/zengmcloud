import { parseNationalBroadcasts } from "./nationalBroadcasts.ts";
import type { CollegeGameKind } from "./collegeTypes.ts";
import type { NationalBroadcast } from "./types.ts";

// COLLEGE NETWORKS: the TV networks of a School Info file (its "networks"),
// each with its score bug - for college games, which the pro networks never
// carry. The game has none of its own (real ones are trademarks, so they
// come only from a file). A game goes to one of its conference's networks
// (its home school's, out of conference): `confs` says which conferences a
// network carries and its share of their games, `others` its share of every
// conference not listed. Games with a ranked school go to the `top`
// networks among those, if any carry the conference (the big networks over
// a conference's own channel). The national tournaments go to the networks
// listed for them (`tourneys`). `from`/`to` as a national network's.
export type CollegeNetwork = NationalBroadcast & {
	confs?: Record<string, number>;
	others?: number;
	top?: boolean;
	tourneys?: ("national" | "second")[];
};

const COLLEGE_KEYS = ["confs", "others", "top", "tourneys"] as const;
const TOURNEYS = ["national", "second"];

const isShare = (x: unknown) =>
	typeof x === "number" && Number.isFinite(x) && x >= 0;

// A file's list of them, or what is wrong with it.
export const parseCollegeNetworks = (
	raw: unknown,
): CollegeNetwork[] | string => {
	if (!Array.isArray(raw)) {
		return "Expected a list of networks.";
	}
	const base = parseNationalBroadcasts(
		raw.map((n) => {
			if (typeof n !== "object" || n === null || Array.isArray(n)) {
				return n;
			}
			const rest = { ...(n as Record<string, unknown>) };
			for (const key of COLLEGE_KEYS) {
				delete rest[key];
			}
			return rest;
		}),
	);
	if (typeof base === "string") {
		return base;
	}
	const out: CollegeNetwork[] = [];
	for (const [i, n] of base.entries()) {
		const r = raw[i] as Record<string, unknown>;
		const label = n.network;
		if (
			r.confs !== undefined &&
			(typeof r.confs !== "object" ||
				r.confs === null ||
				Array.isArray(r.confs) ||
				!Object.values(r.confs).every(isShare))
		) {
			return `${label}: "confs" should be conference keys with each one's share of games.`;
		}
		if (r.others !== undefined && !isShare(r.others)) {
			return `${label}: "others" should be a share of games.`;
		}
		if (r.top !== undefined && typeof r.top !== "boolean") {
			return `${label}: "top" should be true or false.`;
		}
		if (
			r.tourneys !== undefined &&
			(!Array.isArray(r.tourneys) ||
				r.tourneys.some((t) => !TOURNEYS.includes(t)))
		) {
			return `${label}: "tourneys" should be a list of ${TOURNEYS.join(", ")}.`;
		}
		out.push({
			...n,
			...(r.confs !== undefined
				? { confs: r.confs as Record<string, number> }
				: {}),
			...(r.others !== undefined ? { others: r.others as number } : {}),
			...(r.top !== undefined ? { top: r.top } : {}),
			...(r.tourneys !== undefined
				? { tourneys: r.tourneys as CollegeNetwork["tourneys"] }
				: {}),
		});
	}
	return out;
};

// Where a game falls between 0 and 1, the same every time (so a game is on
// one network on every device, live or watched again).
const spot = (gid: number) => {
	let x = (gid ^ 0x9e3779b9) >>> 0;
	x = Math.imul(x ^ (x >>> 16), 0x85ebca6b) >>> 0;
	x = Math.imul(x ^ (x >>> 13), 0xc2b2ae35) >>> 0;
	x = (x ^ (x >>> 16)) >>> 0;
	return x / 2 ** 32;
};

const shareOf = (n: CollegeNetwork, conf: string | undefined) =>
	conf !== undefined && n.confs?.[conf] !== undefined
		? n.confs[conf]!
		: (n.others ?? 0);

// THE NETWORK A COLLEGE GAME IS ON, of the season's networks (see
// CollegeNetwork): `conf`, the conference key of the school whose games
// these are (the home school's).
export const collegeNetworkFor = (
	networks: CollegeNetwork[],
	game: {
		gid: number;
		kind: CollegeGameKind;
		conf: string | undefined;
		ranked: boolean;
		// (Its season: a network with `from`/`to` only in those - the look
		// it had then.)
		season?: number;
	},
): CollegeNetwork | undefined => {
	const season = game.season;
	if (season !== undefined) {
		networks = networks.filter(
			(n) =>
				(n.from === undefined || season >= n.from) &&
				(n.to === undefined || season <= n.to),
		);
	}
	const tourney =
		game.kind === "ncaa"
			? "national"
			: game.kind === "nit"
				? "second"
				: undefined;
	let pool: { n: CollegeNetwork; share: number }[];
	if (tourney) {
		pool = networks
			.filter((n) => n.tourneys?.includes(tourney))
			.map((n) => ({ n, share: 1 }));
	} else {
		pool = networks
			.map((n) => ({ n, share: shareOf(n, game.conf) }))
			.filter((x) => x.share > 0);
		if (game.ranked && pool.some((x) => x.n.top)) {
			pool = pool.filter((x) => x.n.top);
		}
	}
	const total = pool.reduce((sum, x) => sum + x.share, 0);
	if (total <= 0) {
		return undefined;
	}
	let at = spot(game.gid) * total;
	for (const x of pool) {
		at -= x.share;
		if (at < 0) {
			return x.n;
		}
	}
	return pool.at(-1)!.n;
};
