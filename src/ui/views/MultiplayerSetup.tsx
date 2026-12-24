import { useEffect, useState } from "react";
import { findLeagueHome, setLeagueHome } from "../util/leagueHome.ts";
import { setNextLeagueOnline } from "../util/nextLeagueOnline.ts";
import { realtimeUpdate } from "../util/realtimeUpdate.ts";

// Where the link multiplayer_setup.py ends with comes back to the game.
const MultiplayerSetup = () => {
	const [problem, setProblem] = useState<string | undefined>();
	useEffect(() => {
		void (async () => {
			try {
				const home = await findLeagueHome(location.hash);
				if (home) {
					setLeagueHome(home);
					setNextLeagueOnline(true);
					void realtimeUpdate([], "/new_league", undefined, true);
				} else {
					setProblem(
						"This link is incomplete. Please copy all of it from Google Cloud Shell and try again.",
					);
				}
			} catch {
				setProblem("Couldn't reach Google. Please reload to try again.");
			}
		})();
	}, []);

	return <>{problem ?? "Redirecting..."}</>;
};

export default MultiplayerSetup;
