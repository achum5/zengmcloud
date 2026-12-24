import {
	isAtLeast,
	isGm,
	type PartHere,
} from "../../../common/leaguePeople.ts";
import { idb } from "../../db/index.ts";
import g, { setOnlyWatches } from "../../util/g.ts";

// WHO THIS DEVICE'S PERSON IS in a league with a server of its own
// (common/leaguePeople.ts), as the server last said. It's kept with the league
// on this device, so that a viewer's opens as a viewer's.

// (Undefined: not known yet, or it's no such league.)
let part: PartHere | undefined;

export const partHere = () => part;
export const isModHere = () => isAtLeast(part?.level, "mod");
export const isCoCommissionerHere = () =>
	isAtLeast(part?.level, "coCommissioner");

// The device of somebody who runs neither a team nor the league has all of it
// to see, as in spectator mode, and nothing to do.
export const onlyWatches = () =>
	part !== undefined && !isGm(part) && !isCoCommissionerHere();

// Somebody with no part at all.
export const isViewerHere = () => part !== undefined && part.id === undefined;

const set = (now: PartHere | undefined) => {
	part = now;
	setOnlyWatches(onlyWatches());
};

export const loadPartHere = async () => {
	const lid = g.lid;
	const row =
		typeof lid === "number" ? await idb.meta?.get("leagues", lid) : undefined;
	set(row?.syncServer === true ? row.syncPart : undefined);
};

export const keepPartHere = async (now: PartHere | undefined) => {
	set(now);
	const row = await idb.meta.get("leagues", g.get("lid")!);
	if (row) {
		row.syncPart = now;
		await idb.meta.put("leagues", row);
	}
};
