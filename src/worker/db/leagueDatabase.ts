import { deleteDB } from "@dumbmatter/idb";
import { idb } from "./index.ts";

// WHAT IS KNOWN OF A LEAGUE'S DATABASE without opening it.
export type LeagueDatabase = {
	// Its name, once the league has moved out of its first one (moveLeague.ts).
	name?: string;
	// The one it moved out of, till the league has been opened from there.
	old?: string;
	// How far its rows are packed (packAway.ts): the replays it had through this
	// one, and since then those of the seasons before this one; its box scores
	// through this season. Only so that they needn't be gone through again: the
	// rows say for themselves whether they are packed.
	replaysThrough?: number;
	replaysBefore?: number;
	gamesThrough?: number;
	// The room there is in it that nothing takes, in bytes, about.
	freed?: number;
};
export type LeagueDatabases = Record<number, LeagueDatabase>;

const KEY = "leagueDatabases";

export const firstName = (lid: number) => `league${lid}`;
export const otherName = (lid: number, name: string) =>
	name === firstName(lid) ? `league${lid}moved` : firstName(lid);

export const aboutDatabase = async (lid: number): Promise<LeagueDatabase> => {
	// (The server that runs a league has no such list.)
	const all = (await idb.meta?.get("attributes", KEY)) as
		| LeagueDatabases
		| undefined;
	return all?.[lid] ?? {};
};

export const databaseName = async (lid: number) =>
	(await aboutDatabase(lid)).name ?? firstName(lid);

// undefined: nothing is known of it any more.
export const noteDatabase = async (
	lid: number,
	change: LeagueDatabase | undefined,
) => {
	const tx = await idb.meta.transaction("attributes", "readwrite", {
		durability: "strict",
	});
	const all = { ...((await tx.store.get(KEY)) as LeagueDatabases | undefined) };
	if (change) {
		all[lid] = { ...all[lid], ...change };
	} else {
		delete all[lid];
	}
	await tx.store.put(all, KEY);
	await tx.done;
};

export const deleteLeagueDatabase = async (
	lid: number,
	callbacks?: Parameters<typeof deleteDB>[1],
) => {
	const { name } = await aboutDatabase(lid);
	const first = firstName(lid);
	await deleteDB(first, callbacks);
	if (name !== undefined) {
		await deleteDB(otherName(lid, first), callbacks);
	}
	if (idb.meta) {
		await noteDatabase(lid, undefined);
	}
};
