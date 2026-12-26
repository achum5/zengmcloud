import { smartVanillaOn } from "../core/realisticFrontOffice/isOn.ts";
import { g, local } from "../util/index.ts";
import { defineView } from "../util/defineView.ts";

export default defineView({
	id: "dangerZone",
	load: () => {
		return {
			autoSave: local.autoSave,
			faceAgingPlayers: g.get("faceAgingPlayers"),
			smartCpu: smartVanillaOn(),
		};
	},
});
