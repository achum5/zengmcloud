import { deleteDB } from "@dumbmatter/idb";
import { close } from "./close.ts";
import { idb } from "../../db/index.ts";
import { deviceSaves } from "../sync/deviceSaves.ts";
import { g, logEvent } from "../../util/index.ts";

const remove = async (lid: number) => {
	if (g.get("lid") === lid) {
		await close();
	}

	await deviceSaves.move(lid, undefined);
	await idb.meta.delete("leagues", lid);
	await deleteDB(`league${lid}`, {
		blocked() {
			logEvent({
				type: "error",
				text: "Please close any other open tabs.",
				saveToDb: false,
			});
		},
	});
};

export default remove;
