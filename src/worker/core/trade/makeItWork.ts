import { player } from "../index.ts";
import { idb } from "../../db/index.ts";
import type {
	DraftPick,
	Player,
	TradeTeam,
	TradeTeams,
} from "../../../common/types.ts";
import {
	destinationOf,
	isMultiTeam,
	tradeSides,
	withPiece,
} from "../../../common/tradeSides.ts";
import isUntradable from "./isUntradable.ts";
import { g } from "../../util/index.ts";
import { COMPOSITE_WEIGHTS, POSITIONS } from "../../../common/constants.ts";
import { last } from "../../../common/utils.ts";
import type { ValueChangeCalculator } from "../team/ValueChangeCalculator.ts";
import {
	isWanted,
	paidTooMuch,
	wantsPlayer,
	type PlayerWanted,
} from "./lookingForPlayer.ts";

// A CPU team, where they make no moves.
export const makesNoTrades = (tid: number) =>
	g.get("cpuNoMoves") && !g.get("userTids").includes(tid);
export const NO_MOVES = "We aren't making any trades.";

// What a team has that no help with a trade puts in it: what is ruled out on the
// Trade page (the X column), a player its GM has marked untouchable, and one who
// can't be traded now.
export const offLimits = (t: TradeTeam, x: Player | DraftPick) =>
	"pid" in x
		? t.pidsExcluded.includes(x.pid) ||
			x.untouchableTid === t.tid ||
			isUntradable(x).untradable
		: t.dpidsExcluded.includes(x.dpid);

// What prices a deal for the AI team.
export type TradeValuer = Pick<ValueChangeCalculator, "evaluate"> & {
	// A cheaper read of each piece the search tries, never above evaluate's
	// and the same where it is 0 or less (the smart CPU's own read on top of
	// vanilla's, smartCpu/humanTrades.ts): evaluate is then asked only as far
	// as the pick needs, for the same pick.
	evaluatePiece?: ValueChangeCalculator["evaluate"];
};

export type LookingFor = {
	positions: Set<string>;
	skills: Set<string>;
	draftPicks: boolean;
	prospects: boolean;
	bestCurrentPlayers: boolean;
	// A player of some sort (see lookingForPlayer.ts).
	player?: PlayerWanted;
};

// A piece that is in a trade.
export type PieceInTrade = { tid: number; piece: "pids" | "dpids"; id: number };

// What the AI team at `side` is asked about a trade: all it gets and gives, as
// if it made all of it with the user (the first team). Of three teams or more,
// what the others get and give too, which says where their picks will be.
export const askOf = (teams: TradeTeams, side: number) => {
	const sides = tradeSides(teams);
	const { tid, gives, gets } = sides[side]!;
	return {
		tid,
		pidsAdd: gets.pids,
		pidsRemove: gives.pids,
		dpidsAdd: gets.dpids,
		dpidsRemove: gives.dpids,
		tradingPartnerTid: teams[0].tid,
		...(isMultiTeam(teams)
			? {
					others: sides
						.filter((other) => other.tid !== tid)
						.map((other) => ({
							tid: other.tid,
							pidsAdd: other.gets.pids,
							pidsRemove: other.gives.pids,
						})),
				}
			: undefined),
	};
};

type AssetBase = {
	tid: number;
	dv: number;

	// It is in the trade already, on its way to the user from another team, and would go to the AI team instead
	passedOn?: true;

	// score is only used when applying some sort override that is not dv, with some lookingFor settings
	score: number;
};
type AssetPlayer = AssetBase & {
	type: "player";
	p: Player;
};
type AssetPick = AssetBase & {
	type: "draftPick";
	dp: DraftPick;
};
type Asset = AssetPlayer | AssetPick;

// Add either the highest value asset or the lowest value one that makes the trade good for the AI team.
const tryAddAsset = async (
	teams: TradeTeams,
	// The AI team's place in teams
	side: number,
	holdUserConstant: boolean,
	valueChangeCalculator: TradeValuer,
	prevDv: number,
	firstTry: boolean,
	lookingFor?: LookingFor,
	passOn: readonly PieceInTrade[] = [],
): Promise<TradeTeams | undefined> => {
	const user = teams[0];
	const other = teams[side]!;
	let assets: Asset[] = [];

	// What another team gives the user in this trade can go to a team that still wants something.
	if (prevDv <= 0) {
		for (const { tid, piece, id } of passOn) {
			const base = { dv: 0, tid, passedOn: true as const };
			if (piece === "pids") {
				const p = await idb.cache.players.get(id);
				if (p) {
					assets.push({ ...base, type: "player", score: 1, p });
				}
			} else {
				const dp = await idb.cache.draftPicks.get(id);
				if (dp) {
					assets.push({ ...base, type: "draftPick", score: 0, dp });
				}
			}
		}
	}

	if (!holdUserConstant) {
		// Get all players not in userPids
		const players = await idb.cache.players.indexGetAll(
			"playersByTid",
			user.tid,
		);

		for (const p of players) {
			if (user.pids.includes(p.pid) || offLimits(user, p)) {
				continue;
			}

			assets.push({
				type: "player",
				dv: 0,
				score: 1,
				tid: user.tid,
				p,
			});
		}
	}

	// Get all players not in otherPids
	const players = await idb.cache.players.indexGetAll(
		"playersByTid",
		other.tid,
	);

	// If lookingFor is set, make sure first asset added is from one of the requested positions only
	let lookingForSpecificPositions;
	if (firstTry && lookingFor && lookingFor.positions.size > 0) {
		if (__SPORT === "basketball") {
			// For basketball, convert G/F/C into real positions
			lookingForSpecificPositions = new Set(
				POSITIONS.filter((pos) => {
					for (const pos2 of lookingFor.positions) {
						if (pos.includes(pos2)) {
							return true;
						}
					}
				}),
			);
		} else {
			// Other sports, pass right through
			lookingForSpecificPositions = lookingFor.positions;
		}
	}

	// Looking for a player of some sort, the first asset added is one - and
	// nobody paid more than he will take on is added at all.
	const want = lookingFor?.player;
	const firstPlayer = firstTry && wantsPlayer(want);
	for (const p of players) {
		if (other.pids.includes(p.pid) || offLimits(other, p)) {
			continue;
		}

		if (
			lookingForSpecificPositions &&
			!lookingForSpecificPositions.has(last(p.ratings).pos)
		) {
			continue;
		}

		if (paidTooMuch(p, want) || (firstPlayer && !isWanted(p, want))) {
			continue;
		}

		assets.push({
			type: "player",
			dv: 0,
			score: 1,
			tid: other.tid,
			p,
		});
	}

	if (!lookingForSpecificPositions && !firstPlayer) {
		if (!holdUserConstant) {
			// Get all draft picks not in userDpids
			const draftPicks = await idb.cache.draftPicks.indexGetAll(
				"draftPicksByTid",
				user.tid,
			);

			for (const dp of draftPicks) {
				if (user.dpids.includes(dp.dpid) || offLimits(user, dp)) {
					continue;
				}

				assets.push({
					type: "draftPick",
					dv: 0,
					score: 0,
					tid: user.tid,
					dp,
				});
			}
		}

		// Get all draft picks not in otherDpids
		const draftPicks = await idb.cache.draftPicks.indexGetAll(
			"draftPicksByTid",
			other.tid,
		);

		for (const dp of draftPicks) {
			if (other.dpids.includes(dp.dpid) || offLimits(other, dp)) {
				continue;
			}

			assets.push({
				type: "draftPick",
				dv: 0,
				score: 0,
				tid: other.tid,
				dp,
			});
		}
	}

	// If there are no more to try, stop
	if (assets.length === 0) {
		return;
	}

	// The trade with an asset added.
	const withAsset = (asset: Asset) =>
		withPiece(
			teams,
			asset.tid,
			asset.tid === other.tid ? user.tid : other.tid,
			asset.type === "player" ? "pids" : "dpids",
			asset.type === "player" ? asset.p.pid : asset.dp.dpid,
		);
	// As the valuer takes it.
	const dealWith = (asset: Asset) => askOf(withAsset(asset), side);
	// The valuer's cheaper read of each piece, where the pick goes by value
	// alone (no lookingFor order of its own).
	const lazy =
		valueChangeCalculator.evaluatePiece !== undefined &&
		!(
			lookingFor &&
			(lookingFor.skills.size > 0 ||
				lookingFor.bestCurrentPlayers ||
				lookingFor.prospects ||
				lookingFor.draftPicks)
		);

	// Calculate the value for each asset added to the trade, for use in forward selection
	for (const asset of assets) {
		asset.dv = await (lazy
			? valueChangeCalculator.evaluatePiece!(dealWith(asset))
			: valueChangeCalculator.evaluate(dealWith(asset)));
	}

	if (prevDv > 0) {
		// Here we are trying to find a single asset for the AI to give up (or a negative asset from the user) while still having the trade be favorable to them. So we are discarding assets that are too good to give up. If there is no asset remaining (dv is negative for all assets) then just give up.
		// prevDv condition is basically just for the trading block with lookingFor - we want to make sure the assets we're picking actually move things in the correct direction, which is generally starting with a positive dv and moving down towards 0. Maybe would make sense to put a similar condition for negative dv, but idk if it's needed.
		assets = assets.filter((asset) => asset.dv > 0 && asset.dv < prevDv);
	} else {
		// Going in the opposite direction, make sure this asset actually moves us that way
		assets = assets.filter((asset) => asset.dv > prevDv);
	}

	if (assets.length === 0) {
		return;
	}

	// Sort the assets such that the best assets are listed first. Why best and not worst? Because we already got rid of assets that are so good they would make the trade negative value for the AI. So the AI wants to offer the best asset of its remaining assets, otherwise the trade will remain too unbalanced.
	let lookingForSort = false;
	if (lookingFor) {
		if (lookingFor.skills.size > 0) {
			for (const asset of assets) {
				if (asset.type === "player") {
					const ratings = last(asset.p.ratings);
					for (const skill of lookingFor.skills) {
						asset.score += player.compositeRating(
							ratings,
							COMPOSITE_WEIGHTS[skill]!.ratings,
							COMPOSITE_WEIGHTS[skill]!.weights,
							false,
						);
					}
				}
			}

			lookingForSort = true;
		}

		if (lookingFor.bestCurrentPlayers) {
			for (const asset of assets) {
				if (asset.type === "player") {
					// Asset score for players starts at 0 and draft picks starts at 0, so this will keep all players above draft picks, and also handle adjusting based on skills-adjusted score
					asset.score *= asset.p.valueNoPot;
				}
			}

			lookingForSort = true;
		} else if (lookingFor.prospects) {
			for (const asset of assets) {
				if (asset.type === "player") {
					const ratings = last(asset.p.ratings);
					const potDiff = ratings.pot - ratings.ovr;
					asset.score += potDiff / 20;
				}
			}

			lookingForSort = true;
		}
	}

	if (lookingForSort) {
		assets.sort((a, b) => b.score - a.score);
	} else {
		// This is the default code path, unless lookingFor something!
		if (prevDv > 0) {
			// If prevDv>0, then we're looking for the best asset that keeps dv above 0, which is just the lowest value of dv in this array because above we already filtered out the ones that move this trade negative.
			// High dv means the trade is highly favorable to the AI, so this is sorting from the best asset (lowest dv) to the worst asset (high dv). AI wants to give up the most possible (best asset) while still minimizing dv (so the trade is favorable to them, but at least semi-close to favorable for the other team too).
			assets.sort((a, b) => a.dv - b.dv);
		} else {
			// Otherwise, we're looking to go from negative dv to positive dv. This could be all in one shot (pick the lowest positive dv) or it could require multiple assets (pick the highest negative dv, and then next iteration maybe it can get to positive dv).
			const positiveDv = [];
			const negativeDv = [];
			for (const asset of assets) {
				if (asset.dv > 0) {
					positiveDv.push(asset);
				} else {
					negativeDv.push(asset);
				}
			}
			// What another team put in comes before anything more of the user's.
			positiveDv.sort(
				(a, b) =>
					Number(b.passedOn ?? false) - Number(a.passedOn ?? false) ||
					a.dv - b.dv,
			);
			negativeDv.sort((a, b) => b.dv - a.dv);
			assets = [...positiveDv, ...negativeDv];
		}
	}

	let asset;

	if (lookingFor) {
		const lookingForSomePlayerBeforeDraftPicks =
			firstTry &&
			lookingFor.draftPicks &&
			(lookingFor.bestCurrentPlayers ||
				lookingFor.prospects ||
				lookingFor.skills.size > 0);
		if (
			!lookingForSpecificPositions &&
			!lookingForSomePlayerBeforeDraftPicks &&
			lookingFor.draftPicks
		) {
			// If we're looking for draft picks (and we're done looking for 1 player for a specific position or 1 player with some other sort, if necessary), add draft picks first before players. If there are no draft picks that the AI team is willing to give up, then asset will be undefined and it will try to find a player below.
			asset = assets.find((asset) => asset.type === "draftPick");
		}
	}

	// A valuer with a cheaper read of each piece: the full read asked in the
	// order above until it gives the pick asking it of every piece would have
	// - the first that still works, or else the closest of those that don't.
	if (lazy) {
		const full = (a: Asset) => valueChangeCalculator.evaluate(dealWith(a));
		if (prevDv > 0) {
			for (const a of assets) {
				const dv = await full(a);
				if (dv > 0 && dv < prevDv) {
					asset = a;
					break;
				}
			}
		} else {
			let closest: { a: Asset; dv: number } | undefined;
			for (const a of assets) {
				if (!(a.dv > 0)) {
					asset = closest && closest.dv > a.dv ? closest.a : a;
					break;
				}
				const dv = await full(a);
				if (dv > 0) {
					asset = a;
					break;
				}
				if (dv > prevDv && (!closest || dv > closest.dv)) {
					closest = { a, dv };
				}
			}
			asset ??= closest?.a;
		}
		if (!asset) {
			return;
		}
	}

	// Find the asset that will push the trade value the smallest amount above 0 (i.e. the best asset the AI is willing to give up without making the trade unfavorable to them), or fall back to just adding the worst asset if no single asset is good enough
	if (!asset) {
		// asset is now guaranteed to be defined, since there was a length check above
		asset = assets[0]!;
	}

	return withAsset(asset);
};

/**
 * Make a trade work
 *
 * Have the AI add players/picks until they like the deal. Uses forward selection to try to find the first deal the AI likes.
 *
 * @memberOf core.trade
 * @param {Array.<Object>} teams Array of objects containing the assets for the teams in the trade. The first object is for the user's team and the rest are for the others. Values in the objects are tid (team ID), pids (player IDs) and dpids (draft pick IDs).
 * @param {number} side Which of the others to satisfy, when there are more than one (see workForAll.ts): what it wants comes from the user, and what it can give goes to the user.
 * @param {Array.<Object>} passOn Pieces other teams give the user in this trade that could go to this team instead.
 * @param {boolean} holdUserConstant If true, then players/picks will only be added from the other team. This is useful for the trading block feature.
 * @param {?Object} estValuesCached Estimated draft pick values from trade.getPickValues, or null. Only pass if you're going to call this repeatedly, then it'll be faster if you cache the values up front.
 * @return {Promise.<?Object>} If it works, resolves to a teams object (similar to first input) with the "made it work" trade info. Otherwise, resolves to undefined
 */
const makeItWork = async (
	teams: TradeTeams,
	{
		holdUserConstant,
		lookingFor,
		maxAssetsToAdd = Infinity,
		passOn,
		side = 1,
		valueChangeCalculator,
	}: {
		holdUserConstant: boolean;
		lookingFor?: LookingFor;
		maxAssetsToAdd?: number;
		passOn?: readonly PieceInTrade[];
		side?: number;
		valueChangeCalculator: TradeValuer;
	},
): Promise<TradeTeams | undefined> => {
	if (makesNoTrades(teams[side]!.tid)) {
		return undefined;
	}
	let initialSign: -1 | 1;
	let added = 0;

	let prevDv = await valueChangeCalculator.evaluate(askOf(teams, side));

	if (prevDv > 0) {
		// Try to make trade better for user's team
		initialSign = 1;
	} else {
		// Try to make trade better for AI team
		initialSign = -1;
	}

	let prevTeams: TradeTeams = teams;
	while (true) {
		// Add assets until this trade is just barely good enough for the AI
		const newTeams = await tryAddAsset(
			prevTeams,
			side,
			holdUserConstant,
			valueChangeCalculator,
			prevDv,
			added === 0,
			lookingFor,
			// (Not what it has been sent by now.)
			passOn?.filter(
				({ tid, piece, id }) =>
					destinationOf(
						prevTeams,
						prevTeams.find((t) => t.tid === tid)!,
						piece,
						id,
					) === prevTeams[0].tid,
			),
		);

		if (!newTeams) {
			// No improvement to offer found

			const dv = await valueChangeCalculator.evaluate(askOf(prevTeams, side));

			if (dv > 0) {
				return prevTeams;
			}

			return;
		}

		added += 1;

		const dv = await valueChangeCalculator.evaluate(askOf(newTeams, side));

		// If adding assets moves the trade in the wrong direction, stop
		const dvDiffSign = Math.sign(prevDv - dv);

		if (dvDiffSign !== initialSign) {
			if (prevDv > 0) {
				return prevTeams;
			}

			return;
		}

		if (initialSign === -1) {
			// Looking for a trade that the AI will accept
			if (dv > 0) {
				// Run another round of makeItWork in the opposite direction, which will make the end result of this stable (clicking the "What would make this deal work?" button won't do anything)
				const newMaxAssetsToAdd = maxAssetsToAdd - added;
				if (newMaxAssetsToAdd > 0) {
					return makeItWork(newTeams, {
						holdUserConstant,
						maxAssetsToAdd: newMaxAssetsToAdd,
						passOn,
						side,
						valueChangeCalculator,
					});
				}
				return newTeams;
			}
		} else {
			// Looking for the closest to dv=0 that the AI will accept
			if (dv < 0 && prevDv > 0) {
				return prevTeams;
			}
		}

		if (added >= maxAssetsToAdd) {
			if (dv > 0) {
				return newTeams;
			}

			return;
		}

		prevTeams = newTeams;
		prevDv = dv;
	}
};

export default makeItWork;
