import clsx from "clsx";
import { useEffect, useEffectEvent, useRef, useState } from "react";
import type { FirebaseConfig } from "../../common/firebaseConfig.ts";
import {
	findLeagueHome,
	forgetLeagueHome,
	getLeagueHome,
	setLeagueHome,
} from "../util/leagueHome.ts";
import { CopyableText } from "./CopyableText.tsx";
import { HelpPopover } from "./HelpPopover.tsx";

// Google's database places, by the clock here: the nearest of a few.
const placeNearby = () => {
	const zone = Intl.DateTimeFormat().resolvedOptions().timeZone;
	const [area] = zone.split("/");
	return area === "Europe" || area === "Africa"
		? "eur3"
		: area === "Asia"
			? "asia-southeast1"
			: area === "Australia"
				? "australia-southeast1"
				: "nam5";
};

// What makes the storage, in the terminal Google gives everybody in the browser
// (public/multiplayer_setup.py). On a phone that terminal can't be pasted into:
// there it's a line to type.
const SetupCommand = () => {
	const site = location.origin;
	const [typed] = useState(
		() => window.matchMedia("(pointer: coarse)").matches,
	);
	const label = "Setup command";
	const description = (
		<>
			{typed ? "Type" : "Run"} this in{" "}
			<a
				href="https://shell.cloud.google.com/?hl=en&show=terminal"
				target="_blank"
				rel="noopener noreferrer"
			>
				Google Cloud Shell
			</a>
			. It's free, and gives you the name to enter below.
		</>
	);

	return typed ? (
		<div className="mb-3">
			<div className="form-label">{label}</div>
			<code className="fs-6 text-nowrap">{`curl ${site}/m|bash`}</code>
			<div className="form-text">{description}</div>
		</div>
	) : (
		<CopyableText
			className="mb-3"
			label={label}
			value={`python3 <(curl -fsSL ${site}/multiplayer_setup.py) ${site} ${placeNearby()}`}
			description={description}
		/>
	);
};

// A name as the setup makes them, all of it there.
const WHOLE_NAME = /^bbgm-[\da-z]{10}$/;

// The field that says where a multiplayer league is kept online: the name of
// the storage in its owner's Google account (util/leagueHome.ts). `home` is
// undefined until it's the name of one.
export const OnlineStorage = ({
	home,
	setHome,
}: {
	home: FirebaseConfig | undefined;
	setHome: (home: FirebaseConfig | undefined) => void;
}) => {
	const [text, setText] = useState(home?.projectId ?? "");
	const [problem, setProblem] = useState<string | undefined>();
	const latest = useRef(text);

	const found = (config: FirebaseConfig) => {
		latest.current = config.projectId;
		setText(config.projectId);
		setProblem(undefined);
		setHome(config);
	};

	// (Set up in another tab, by the link it ends with.)
	const otherTab = useEffectEvent(() => {
		const config = getLeagueHome();
		if (config) {
			found(config);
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
		let config;
		let problem = "There's no online storage with that name.";
		try {
			config = await findLeagueHome(typed);
		} catch {
			problem = "Couldn't reach Google. Try again.";
		}
		if (latest.current !== typed) {
			return;
		}
		if (config) {
			setLeagueHome(config);
			found(config);
		} else {
			setProblem(problem);
		}
	};

	return (
		<>
			{home ? null : <SetupCommand />}
			<div className="mb-3">
				<label className="form-label" htmlFor="online-storage">
					Online storage
				</label>
				<HelpPopover className="ms-1" title="Online storage">
					<p>
						A multiplayer league needs a copy online. It goes in your own Google
						account, for free and without a credit card. Your friends don't need
						one.
					</p>
					<p className="mb-0">
						You only set this up once. On another device, enter the same name.
					</p>
				</HelpPopover>
				<input
					id="online-storage"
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
						setHome(undefined);
						if (WHOLE_NAME.test(typed.trim()) || typed.includes("~")) {
							void find(typed);
						}
					}}
					onBlur={() => {
						if (text.trim() === "") {
							forgetLeagueHome();
						} else if (!home) {
							void find(text);
						}
					}}
				/>
				{problem ? <div className="invalid-feedback">{problem}</div> : null}
			</div>
		</>
	);
};
