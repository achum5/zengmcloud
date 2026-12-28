import type { Hand } from "../../../common/playerGear.ts";
import type { Player } from "../../../common/types.ts";
import { LEFT_HANDED } from "../../data/realHands.ts";

// THE HAND THE REAL MAN SHOOTS WITH (data/realHands.ts), put on him
// (Player.hand) wherever a real player comes into a league, and by League
// Settings' Apply Real Shooting Hands (realHandsNow.ts). A made-up player has
// none: his is by chance (court3d lefty.ts).

let lefties: Set<string> | undefined;

export const realHandOf = (srID: unknown): Hand | undefined => {
	if (__SPORT !== "basketball" || typeof srID !== "string" || srID === "") {
		return undefined;
	}
	lefties ??= new Set(LEFT_HANDED.trim().split(/\s+/));
	return lefties.has(srID) ? "L" : "R";
};

// In place. True: he changed.
export const putRealHand = (
	p: Pick<Player, "hand"> & { srID?: unknown },
): boolean => {
	const hand = realHandOf(p.srID);
	if (hand === undefined || p.hand === hand) {
		return false;
	}
	p.hand = hand;
	return true;
};
