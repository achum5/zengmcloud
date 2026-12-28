import { getMetaAttribute } from "../db/metaAttributes.ts";
import { idb } from "../db/index.ts";
import { nextLid } from "../core/league/unfinishedLeagues.ts";

export const getNewLeagueLid = async () => {
	const cursor = await (
		await idb.meta.transaction("leagues")
	).store.openCursor(undefined, "prev");
	return nextLid(
		cursor?.value.lid,
		await getMetaAttribute("unfinishedLeagues"),
	);
};
