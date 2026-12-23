import fastDeepEqual from "fast-deep-equal";
import { idb } from "../db/index.ts";
import g from "./g.ts";
import {
	commonShoeFor,
	realShoeFor,
	realShoesOf,
	type RealShoes,
} from "../../common/realShoes.ts";
import type { GameAttributesLeague, Player } from "../../common/types.ts";
import { isSchoolTid } from "../../common/college.ts";

// THE REAL SHOES REAL TEAM INFO LISTS (see common/realShoes.ts), put on in a
// real players league: its list, to pick from in Customize Player, and on
// each player it names, his shoes season by season (Player.realShoes) - a
// player it doesn't name wears his own. Put on as its teams' looks are: in a
// new real players league, each new season, and by Apply Team Info. Nothing
// listed: the league's are left as they are. True: anything changed.
export const applyRealShoes = async (
	shoes: RealShoes | undefined,
	save: (
		attributes: Partial<
			Pick<GameAttributesLeague, "realShoeList" | "realShoesCommon">
		>,
	) => Promise<unknown>,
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
	const common = shoes.common ?? {};
	if (!fastDeepEqual(leagueShoes().common ?? {}, common)) {
		await save({ realShoesCommon: common });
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

const leagueShoes = (): Pick<RealShoes, "list" | "common"> => ({
	list: Object.hasOwn(g, "realShoeList") ? g.get("realShoeList") : {},
	common: Object.hasOwn(g, "realShoesCommon") ? g.get("realShoesCommon") : {},
});

// The real shoes he wears in a season of this league: his own, or - nobody
// having said - one of those the rest of the league wore then. (Not a school's
// players: their schools' makers dress them.)
export const leagueShoeFor = (
	p: Pick<Player, "realShoes" | "tid"> & { pid?: number },
	season: number,
	// (The team he is seen with, if not the one he is on now.)
	tid: number = p.tid,
): string | undefined =>
	realShoeFor(p.realShoes, season) ??
	(isSchoolTid(tid) || p.pid === undefined
		? undefined
		: commonShoeFor(leagueShoes(), p.pid, season));
