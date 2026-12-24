import { useEffect, useState } from "react";
import { unpackConfig } from "../../common/leagueInvite.ts";
import { setLeagueHome } from "../util/leagueHome.ts";
import { setNextLeagueOnline } from "../util/nextLeagueOnline.ts";
import { realtimeUpdate } from "../util/realtimeUpdate.ts";

// Where the link multiplayer_setup.py ends with comes back to the game.
const MultiplayerSetup = () => {
	const [config] = useState(() => unpackConfig(location.hash.slice(1)));
	useEffect(() => {
		if (config) {
			setLeagueHome(config);
			setNextLeagueOnline(true);
			void realtimeUpdate([], "/new_league", undefined, true);
		}
	}, [config]);

	if (config) {
		return <>Redirecting...</>;
	}

	return (
		<>
			This link is incomplete. Please copy all of it from Google Cloud Shell and
			try again.
		</>
	);
};

export default MultiplayerSetup;
