import { useEffect, useState } from "react";
import { packConfig, unpackConfig } from "../../common/leagueInvite.ts";
import { CopyableText } from "../components/CopyableText.tsx";
import { LeagueHomeSetup } from "../components/LeagueHomeSetup.tsx";
import { NewLeagueButtons } from "../components/NewLeagueButtons.tsx";
import useTitleBar from "../hooks/useTitleBar.tsx";
import {
	forgetLeagueHome,
	getLeagueHome,
	setLeagueHome,
} from "../util/leagueHome.ts";

// Starting a league for friends, in its three steps. The first is done once,
// and says so when it is.
const Multiplayer = () => {
	useTitleBar({ title: "Multiplayer" });

	const [home, setHome] = useState(getLeagueHome);

	// (The link the one-line setup ends with: multiplayer_setup.py. It's what
	// tells another device about it, too.)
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
			<p>
				Here you can start a league to play with your friends. Everybody runs
				their own team from their own phone or computer, and every trade,
				signing, and game shows up for everybody.
			</p>
			<p>
				Did a friend send you a link? Then you don't need any of this.{" "}
				<a href="/join">Join their league here.</a>
			</p>

			<h2 className="mt-4">
				Step 1: Set up online storage{" "}
				{home ? (
					<span
						className="glyphicon glyphicon-ok text-success fs-5"
						role="img"
						aria-label="Done"
					/>
				) : null}
			</h2>
			{home ? (
				<>
					<p>
						<b className="text-success">Success!</b> This device is connected to
						your online storage, <b>{home.projectId}</b>. It's in your Google
						account, and your multiplayer leagues will be stored there.
					</p>
					<details>
						<summary className="mb-2">
							Start leagues from another device too
						</summary>
						<CopyableText
							className="mb-3"
							label="Send yourself this link and open it on the other device. It tells that device where your online storage is."
							value={`${location.origin}/multiplayer_setup#${packConfig(home)}`}
						/>
						<p>
							Want to use different online storage on this device?{" "}
							<button
								type="button"
								className="btn btn-link p-0 align-baseline"
								onClick={() => {
									forgetLeagueHome();
									setHome(undefined);
								}}
							>
								Set it up here.
							</button>{" "}
							The leagues you already have stay where they are.
						</p>
					</details>
				</>
			) : (
				<LeagueHomeSetup onReady={setHome} />
			)}

			<h2 className="mt-4">Step 2: Create a league</h2>
			{home ? (
				<>
					<p>What kind of league do you want to play?</p>
					<div className="d-flex flex-wrap gap-3">
						<NewLeagueButtons online />
					</div>
				</>
			) : (
				<p className="text-body-secondary">
					When step 1 is done, you create a league here, just like any other.
				</p>
			)}

			<h2 className="mt-4">Step 3: Invite your friends</h2>
			<p className={home ? undefined : "text-body-secondary"}>
				Once your league is created, you get a link to send to your friends.
				They open it, pick a team, and they're in.
			</p>

			<p className="mt-4">
				<a href="/multiplayer_help">Read more about how multiplayer works.</a>
			</p>
		</div>
	);
};

export default Multiplayer;
