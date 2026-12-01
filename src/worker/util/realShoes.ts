import fastDeepEqual from "fast-deep-equal";
import { idb } from "../db/index.ts";
import g from "./g.ts";
import { realShoesOf, type RealShoes } from "../../common/realShoes.ts";

// THE REAL SHOES REAL TEAM INFO LISTS (see common/realShoes.ts), put on in a
// real players league: its list, to pick from in Customize Player, and on
// each player it names, his shoes season by season (Player.realShoes) - a
// player it doesn't name wears his own. Put on as its teams' looks are: in a
// new real players league, each new season, and by Apply Team Info. Nothing
// listed: the league's are left as they are. True: anything changed.
export const applyRealShoes = async (
	shoes: RealShoes | undefined,
	save: (attributes: { realShoeList: RealShoes["list"] }) => Promise<unknown>,
): Promise<boolean> => {
	if (shoes === undefined) {
		return false;
	}
	let changed = false;
	const list = Object.hasOwn(g, "realShoeList") ? g.get("realShoeList") : {};
	if (!fastDeepEqual(list, shoes.list)) {
		await save({ realShoeList: shoes.list });
		changed = true;
	}
	for (const p of await idb.cache.players.getAll()) {
		const realShoes = realShoesOf(shoes, p.srID);
		if (fastDeepEqual(realShoes, p.realShoes)) {
			continue;
		}
		if (realShoes) {
			p.realShoes = realShoes;
		} else {
			delete p.realShoes;
		}
		await idb.cache.players.put(p);
		changed = true;
	}
	return changed;
};
