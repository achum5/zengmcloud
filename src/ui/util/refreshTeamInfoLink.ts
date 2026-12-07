import { toWorker } from "./toWorker.ts";

// Global Settings' Team Info brought up to date with the link it was loaded
// from (worker core/league/realTeamInfoFile.ts), passing the link in its box
// on this device (LoadFromURL keeps it as JSON in localStorage) for copies
// saved before the link was kept with them.
export const refreshTeamInfoLink = (now = false) => {
	let fallbackURL: string | undefined;
	try {
		const stored = localStorage.getItem("realTeamInfoURL");
		const url = stored === null ? undefined : JSON.parse(stored);
		if (typeof url === "string" && url.trim() !== "") {
			fallbackURL = url.trim();
		}
	} catch {
		// No storage or not its JSON: only a link kept with the copy.
	}
	return toWorker("main", "refreshRealTeamInfo", { fallbackURL, now }).catch(
		(error) => {
			console.warn(error);
			return false;
		},
	);
};
