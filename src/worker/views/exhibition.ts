import { getDefaultSettings } from "./newLeague.ts";
import { defineView } from "../util/defineView.ts";

export default defineView({
	id: "exhibition",
	load: () => {
		const defaultSettings = {
			...getDefaultSettings(),
			numActiveTeams: undefined,
		};

		return {
			defaultSettings,
		};
	},
});
