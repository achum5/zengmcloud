import type {
	TradeDestinations,
	TradeEventAsset,
	TradeEventTeams,
} from "./types.ts";

// WHO GETS WHAT IN A TRADE, of any number of teams. A trade being put together
// is a list of teams, each with the pieces it gives up (types.ts TradeTeams)
// and, with three or more, the team each of those goes to. With two there is
// only one place a piece can go, so nothing says so. Everything that moves,
// counts or judges a trade asks here instead of taking "the other team".

export type TradeAssets = { pids: number[]; dpids: number[] };

type Piece = keyof TradeAssets;

export type TradeTeamLike = Readonly<{
	tid: number;
	pids: number[];
	dpids: number[];
	to?: TradeDestinations;
}>;
type Teams = readonly TradeTeamLike[];

// The most teams a trade put together by a person can have. (None of the 170
// NBA trades of 2023-24 to 2025-26 had more.)
export const MAX_TRADE_TEAMS = 5;

// Nothing below counts on this number: it is what "a trade" was before there
// were others, and what needs no destinations.
export const isMultiTeam = (teams: readonly unknown[]) => teams.length > 2;

// The team a piece of `from`'s goes to. Said for it, if that team is in the
// trade: if not, the first of the others.
export const destinationOf = (
	teams: Teams,
	from: TradeTeamLike,
	piece: Piece,
	id: number,
): number => {
	const others = teams.filter(({ tid }) => tid !== from.tid);
	if (others.length > 1) {
		const said = from.to?.[piece][id];
		if (said !== undefined && others.some(({ tid }) => tid === said)) {
			return said;
		}
	}
	return others[0]!.tid;
};

export type TradeSide = {
	tid: number;
	gives: TradeAssets;
	gets: TradeAssets;
};

// Each team's side of it, in the order of the teams.
export const tradeSides = (teams: Teams): TradeSide[] =>
	teams.map((t) => {
		const gets: TradeAssets = { pids: [], dpids: [] };
		for (const from of teams) {
			if (from.tid === t.tid) {
				continue;
			}
			for (const piece of ["pids", "dpids"] as const) {
				gets[piece].push(
					...from[piece].filter(
						(id) => destinationOf(teams, from, piece, id) === t.tid,
					),
				);
			}
		}
		return { tid: t.tid, gives: { pids: t.pids, dpids: t.dpids }, gets };
	});

// The same trade with a piece of `from`'s going to `to`: one more in it, or one
// already in it sent there instead.
export const withPiece = <T extends readonly TradeTeamLike[]>(
	teams: T,
	from: number,
	to: number,
	piece: Piece,
	id: number,
): T =>
	teams.map((t) =>
		t.tid !== from
			? t
			: {
					...t,
					[piece]: t[piece].includes(id) ? t[piece] : [...t[piece], id],
					...(isMultiTeam(teams)
						? {
								to: {
									pids: { ...t.to?.pids },
									dpids: { ...t.to?.dpids },
									[piece]: { ...t.to?.[piece], [id]: to },
								},
							}
						: undefined),
				},
	) as unknown as T;

// The teams each team sends a piece to or gets one from.
export const tradedWith = (teams: Teams): Map<number, Set<number>> => {
	const out = new Map(teams.map(({ tid }) => [tid, new Set<number>()]));
	for (const from of teams) {
		for (const piece of ["pids", "dpids"] as const) {
			for (const id of from[piece]) {
				const to = destinationOf(teams, from, piece, id);
				out.get(from.tid)!.add(to);
				out.get(to)!.add(from.tid);
			}
		}
	}
	return out;
};

// THE NBA'S RULE for a trade of three teams or more: every team in it deals
// with at least two of the others. Without it, two separate trades could be
// put together as one to get round the salary cap. The first team that doesn't,
// if any.
export const dealsWithTooFew = (teams: Teams): number | undefined => {
	if (!isMultiTeam(teams)) {
		return undefined;
	}
	const partners = tradedWith(teams);
	return teams.find(({ tid }) => partners.get(tid)!.size < 2)?.tid;
};

// Its destinations as they are kept: only with three teams or more, and only
// for pieces that are in it.
export const withDestinations = <T extends TradeTeamLike>(
	teams: readonly T[],
): T[] =>
	teams.map((t) => {
		const { to: _, ...rest } = t;
		if (!isMultiTeam(teams)) {
			return rest as T;
		}
		const said = (piece: Piece) =>
			Object.fromEntries(
				t[piece].map((id) => [id, destinationOf(teams, t, piece, id)]),
			);
		return { ...rest, to: { pids: said("pids"), dpids: said("dpids") } } as T;
	});

// A TRADE THAT WAS MADE (the trade event): each team's list is what it got.

type Made = {
	tids: readonly number[];
	teams?: TradeEventTeams;
};

// The team that gave up a piece the team at `side` got.
export const giverOf = (
	tids: readonly number[],
	side: number,
	asset: { fromTid?: number },
): number => asset.fromTid ?? tids[side === 0 ? 1 : 0]!;

// What a team gave up in it, each piece with the team that got it.
export const gaveIn = (
	event: Made,
	tid: number,
): { asset: TradeEventAsset; toTid: number }[] =>
	(event.teams ?? []).flatMap(({ assets }, side) =>
		assets
			.filter((asset) => giverOf(event.tids, side, asset) === tid)
			.map((asset) => ({ asset, toTid: event.tids[side]! })),
	);

// The team that gave up the most of what a team got (the one it got its first
// piece from, if even): "from the Celtics" for a page with room for one.
export const mainGiver = (event: Made, side: number): number => {
	const from = new Map<number, number>();
	for (const asset of event.teams?.[side]?.assets ?? []) {
		const tid = giverOf(event.tids, side, asset);
		from.set(tid, (from.get(tid) ?? 0) + ("pid" in asset ? 1 : 0.5));
	}
	return (
		[...from].sort((a, b) => b[1] - a[1])[0]?.[0] ??
		event.tids[side === 0 ? 1 : 0]!
	);
};

// "three-team"
export const teamsInWords = (n: number) =>
	`${["zero", "one", "two", "three", "four", "five", "six", "seven", "eight"][n] ?? n}-team`;
