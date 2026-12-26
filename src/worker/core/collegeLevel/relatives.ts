import type { Player, PlayerWithoutKey } from "../../../common/types.ts";
import { settleFace } from "../../util/face.ts";
import { idb } from "../../db/index.ts";
import { player } from "../index.ts";
import { PROS_PER_CLASS } from "./setup.ts";

// Relatives (sons and brothers of players before them) for a high school
// class, as BBGM gives each draft class (draft/genPlayers.ts addRelatives).
// With a college level the draft's prospects come out of these classes, so
// without this only the overseas share of a class had relatives and a
// league's relatives thinned out to a fifth of BBGM's (college-pro audit,
// 2026-12-08). The class's likely pros get the rolls, as many as a class
// sends to the draft, so a league has about as many relatives as BBGM's.
// Each is saved now (a relative needs a pid); his school comes from
// recruiting, not his relative's.
export const addClassRelatives = async (
	players: PlayerWithoutKey[],
	n = PROS_PER_CLASS(),
) => {
	const likelyPros = players
		.filter((p) => !p.real)
		.sort((a, b) => b.value - a.value)
		.slice(0, n);
	for (const p of likelyPros) {
		if ((p as Player).pid === undefined) {
			await idb.cache.players.add(p);
			settleFace(p);
		}
		await player.addRelatives(p as Player);
		p.college = "";
	}
};
