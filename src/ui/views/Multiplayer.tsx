import { useEffect, useState } from "react";
import { unpackConfig } from "../../common/leagueInvite.ts";
import { LeagueHomeSetup } from "../components/LeagueHomeSetup.tsx";
import { NewLeagueButtons } from "../components/NewLeagueButtons.tsx";
import useTitleBar from "../hooks/useTitleBar.tsx";
import {
	forgetLeagueHome,
	getLeagueHome,
	setLeagueHome,
} from "../util/leagueHome.ts";

// Starting a league for friends: the one-time setup first, where it hasn't
// been done, and then the kinds of league there are.
const Multiplayer = () => {
	useTitleBar({ title: "Start a multiplayer league" });

	const [home, setHome] = useState(getLeagueHome);

	// (Set up by the one-line script, which ends on this page: multiplayer_setup.py.)
	useEffect(() => {
		const config = unpackConfig(location.hash.slice(1));
		if (config) {
			setLeagueHome(config);
			setHome(config);
			history.replaceState(history.state, "", "/multiplayer");
		}
	}, []);

	return (
		<div style={{ maxWidth: 600 }}>
			{home ? (
				<>
					<div className="d-flex flex-wrap gap-3 mb-3">
						<NewLeagueButtons online />
					</div>
					<div className="text-body-secondary">
						Kept in your Google project {home.projectId}.{" "}
						<button
							type="button"
							className="btn btn-link p-0 align-baseline"
							onClick={() => {
								forgetLeagueHome();
								setHome(undefined);
							}}
						>
							Use another
						</button>
					</div>
				</>
			) : (
				<LeagueHomeSetup onReady={setHome} />
			)}
			<div className="mt-3">
				Got a link from a friend? <a href="/join">Join their league</a>
			</div>
		</div>
	);
};

export default Multiplayer;
