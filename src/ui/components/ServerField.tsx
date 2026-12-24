import clsx from "clsx";
import { useEffect, useEffectEvent, useRef, useState } from "react";
import {
	findLeagueHome,
	forgetLeagueHome,
	getLeagueHome,
	isWholeName,
	nameOfHome,
	setLeagueHome,
	type LeagueHome,
} from "../util/leagueHome.ts";
import { CopyableText } from "./CopyableText.tsx";
import { CLOUD_SHELL, ServerHelp, SetupHelp } from "./MultiplayerHelp.tsx";

// Where Google has its computers, by the clock here: the nearest of a few.
const placeNearby = () => {
	const zone = Intl.DateTimeFormat().resolvedOptions().timeZone;
	const [area] = zone.split("/");
	return area === "Europe" || area === "Africa"
		? "europe-west1"
		: area === "Asia"
			? "asia-southeast1"
			: area === "Australia"
				? "australia-southeast1"
				: "us-central1";
};

// What sets the server up, in the terminal Google gives everybody in the browser
// (public/multiplayer_setup.py). On a phone that terminal can't be pasted into:
// there it's a line to type.
export const SetupCommand = () => {
	const site = location.origin;
	const [typed] = useState(
		() => window.matchMedia("(pointer: coarse)").matches,
	);
	const label = "Setup command";
	const help = <SetupHelp typed={typed} />;
	const description = (
		<>
			{typed ? "Type" : "Run"} this in{" "}
			<a href={CLOUD_SHELL} target="_blank" rel="noopener noreferrer">
				Google Cloud Shell
			</a>
			. It gives you the name to enter below.
		</>
	);

	return typed ? (
		<div className="mb-3">
			<div className="form-label">
				{label}
				{help}
			</div>
			<code className="fs-6 text-nowrap">{`curl ${site}/m|bash`}</code>
			<div className="form-text">{description}</div>
		</div>
	) : (
		<CopyableText
			className="mb-3"
			help={help}
			label={label}
			value={`python3 <(curl -fsSL ${site}/multiplayer_setup.py) ${site} ${placeNearby()}`}
			description={description}
		/>
	);
};

// The field that says where a multiplayer league is played: the name of the
// server in its owner's Google account (util/leagueHome.ts). `home` is
// undefined until it's the name of one.
export const ServerField = ({
	home,
	setHome,
	linked = true,
}: {
	home: LeagueHome | undefined;
	setHome: (home: LeagueHome | undefined) => void;
	// To what is on it (views/MultiplayerSetup.tsx).
	linked?: boolean;
}) => {
	const [text, setText] = useState(home ? nameOfHome(home) : "");
	const [problem, setProblem] = useState<string | undefined>();
	const [looking, setLooking] = useState(false);
	const latest = useRef(text);

	const found = (home: LeagueHome) => {
		const name = nameOfHome(home);
		latest.current = name;
		setText(name);
		setProblem(undefined);
		setHome(home);
	};

	// (Set up in another tab, by the link it ends with.)
	const otherTab = useEffectEvent(() => {
		const home = getLeagueHome();
		if (home) {
			found(home);
		}
	});
	useEffect(() => {
		const changed = () => {
			otherTab();
		};
		window.addEventListener("storage", changed);
		return () => {
			window.removeEventListener("storage", changed);
		};
	}, []);

	const find = async (typed: string) => {
		let home;
		let problem = "There's no server with that name.";
		setLooking(true);
		try {
			home = await findLeagueHome(typed);
		} catch {
			problem = "Couldn't reach Google. Try again.";
		}
		if (latest.current !== typed) {
			return;
		}
		setLooking(false);
		if (home) {
			setLeagueHome(home);
			found(home);
		} else {
			setProblem(problem);
		}
	};

	return (
		<>
			{home ? null : <SetupCommand />}
			<div className="mb-3">
				<label className="form-label" htmlFor="league-server">
					Server
				</label>
				<ServerHelp />
				<input
					id="league-server"
					className={clsx("form-control", {
						"is-valid": home,
						"is-invalid": problem,
					})}
					type="text"
					autoCapitalize="off"
					autoComplete="off"
					autoCorrect="off"
					placeholder="bbgm-..."
					spellCheck={false}
					value={text}
					onChange={(event) => {
						const typed = event.target.value;
						latest.current = typed;
						setText(typed);
						setProblem(undefined);
						setLooking(false);
						setHome(undefined);
						if (isWholeName(typed.split("#").at(-1)!)) {
							void find(typed);
						}
					}}
					onBlur={() => {
						if (text.trim() === "") {
							forgetLeagueHome();
						} else if (!home && !looking) {
							void find(text);
						}
					}}
				/>
				{problem ? <div className="invalid-feedback">{problem}</div> : null}
				{looking ? <div className="form-text">Connecting...</div> : null}
				{home && linked ? (
					<div className="form-text">
						<a href="/multiplayer_setup">Leagues and cost</a>
					</div>
				) : null}
			</div>
		</>
	);
};
