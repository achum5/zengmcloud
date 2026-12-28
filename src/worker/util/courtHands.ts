import { cleanPlayerGear, type Hand } from "../../common/playerGear.ts";
import { realGearFor } from "../../common/realGear.ts";
import type { ReplayLooks } from "../../common/types.ts";
import { playersShown } from "./exhibitionPlayers.ts";

// THE HAND EACH MAN SHOOTS AND DRIBBLES WITH in the 3D game (see court3d
// lefty.ts), put on his line of the box score where it is known: picked for
// him in Customize Player, or the real man's (Player.hand, or Team Info's). As
// it was that night on a replay that kept how everyone looked, otherwise as he
// is now. (Not known: by chance, as many left-handers as in the NBA.)
export const putHands = async (
	boxScore: { season?: number; teams?: { players?: any[] }[] },
	looksThen: ReplayLooks | undefined,
	season: number,
) => {
	const lines = (boxScore.teams ?? []).flatMap((t) => t.players ?? []);
	const now = new Map<number, Hand | undefined>();
	const want = lines
		.map((p) => p.pid)
		.filter(
			(pid): pid is number =>
				typeof pid === "number" && pid >= 0 && !looksThen?.players[pid],
		);
	if (want.length > 0) {
		for (const p of await playersShown(want)) {
			now.set(
				p.pid,
				cleanPlayerGear(p.gear)?.hand ??
					p.hand ??
					realGearFor(p.realGear, season)?.hand,
			);
		}
	}
	for (const line of lines) {
		const kept = looksThen?.players[line.pid];
		const hand = kept
			? (kept.gear?.hand ?? kept.realGear?.hand)
			: now.get(line.pid);
		if (hand) {
			line.hand = hand;
		}
	}
};
