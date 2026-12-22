import type { SportsbookMarket } from "../../../common/types.ts";
import { liveGamesNow, quoteStands } from "./liveGames.ts";
import { livePropStands } from "./liveProps.ts";

// Whether the book takes this bet on a game being played live, at the line and
// the price it has now or had a moment ago.
// Undefined: the bet isn't on one.
export const checkLiveBet = async (
	market: SportsbookMarket,
	americanOdds: number,
): Promise<"stands" | "moved" | "gone" | undefined> => {
	if (!("gid" in market)) {
		return undefined;
	}
	const game = (await liveGamesNow()).find(({ gid }) => gid === market.gid);
	if (!game) {
		return undefined;
	}
	const { home, away, day } = game;
	if (
		market.type === "playerProp" ||
		market.type === "playerMilestone" ||
		market.type === "teamGameProp" ||
		market.type === "gameProp"
	) {
		return livePropStands(game, market, americanOdds);
	}

	// (As a bet made before it: see bets.ts findGameForMarket.)
	market.homeTid = home.tid;
	market.awayTid = away.tid;
	market.day = day;
	if (market.type === "gameTotal") {
		const { line, side } = market;
		return quoteStands(
			game,
			americanOdds,
			({ total }) => (total?.line === line ? total[side] : undefined),
			({ total }) => {
				const over = total?.overAt(line);
				return side === "over" || over === undefined ? over : 1 - over;
			},
		);
	}
	const side =
		market.pickTid === home.tid
			? "home"
			: market.pickTid === away.tid
				? "away"
				: undefined;
	if (!side) {
		return "gone";
	}
	if (market.type === "gameMoneyline") {
		return quoteStands(
			game,
			americanOdds,
			({ moneyline }) => moneyline?.[side],
			({ win }) => (side === "home" ? win : 1 - win),
		);
	}
	const line = side === "home" ? market.line : -market.line;
	return quoteStands(
		game,
		americanOdds,
		({ spread }) =>
			spread && spread.line === line + 0 ? spread[side] : undefined,
		({ spread }) => {
			const cover = spread?.coverAt(-line);
			return side === "home" || cover === undefined ? cover : 1 - cover;
		},
	);
};
