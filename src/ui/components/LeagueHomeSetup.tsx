import { useEffect, useEffectEvent, useState, type ReactNode } from "react";
import type { FirebaseConfig } from "../../common/firebaseConfig.ts";
import {
	consoleUrls,
	parseFirebaseConfig,
} from "../../common/parseFirebaseConfig.ts";
import { unpackConfig } from "../../common/leagueInvite.ts";
import { copyToClipboard } from "../util/copyToClipboard.ts";
import {
	checkLeagueHome,
	getHomeSettingUp,
	getLeagueHome,
	isHomeReady,
	setHomeSettingUp,
	setLeagueHome,
	type HomeCheck,
} from "../util/leagueHome.ts";
import { showNotification } from "../util/showNotification.ts";

// While a step is being done on Google's page, this is how often the project
// is asked whether it is.
const CHECK_EVERY_MS = 5_000;

const GoogleLink = ({ href }: { href: string }) => (
	<a
		className="btn btn-primary"
		href={href}
		target="_blank"
		rel="noopener noreferrer"
	>
		Open Google
	</a>
);

const Waiting = ({ children }: { children: ReactNode }) => (
	<div className="text-body-secondary mt-3" role="status">
		<span className="spinner-border spinner-border-sm me-2" aria-hidden />
		{children}
	</div>
);

const Step = ({
	number,
	title,
	done,
	current,
	children,
}: {
	number: number;
	title: string;
	done: boolean;
	current: boolean;
	children: ReactNode;
}) => (
	<li className="list-group-item" aria-current={current ? "step" : undefined}>
		<div className="d-flex align-items-center">
			<div className="flex-shrink-0 text-center me-2" style={{ width: 24 }}>
				{done ? (
					<span
						className="glyphicon glyphicon-ok text-success"
						role="img"
						aria-label="Done"
					/>
				) : (
					<span className={current ? "fw-bold" : "text-body-secondary"}>
						{number}
					</span>
				)}
			</div>
			<div
				className={
					current ? "fw-bold" : done ? undefined : "text-body-secondary"
				}
			>
				{title}
			</div>
		</div>
		{current ? <div className="mt-2 mb-1">{children}</div> : null}
	</li>
);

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

// The setup done by one line in the terminal Google gives everybody, in the
// browser (public/multiplayer_setup.py). It ends with a link back to the game,
// and opening that is all it takes, here or in another tab.
const OneLine = ({
	onReady,
}: {
	onReady: (config: FirebaseConfig) => void;
}) => {
	const site = location.origin;
	const line = `python3 <(curl -fsSL ${site}/multiplayer_setup.py) ${site} ${placeNearby()}`;
	const [copied, setCopied] = useState(false);
	const [text, setText] = useState("");

	useEffect(() => {
		const otherTab = () => {
			const config = getLeagueHome();
			if (config) {
				onReady(config);
			}
		};
		window.addEventListener("storage", otherTab);
		return () => {
			window.removeEventListener("storage", otherTab);
		};
	}, [onReady]);

	return (
		<ol className="list-group">
			<li className="list-group-item py-3">
				<div className="fw-bold mb-2">1. Copy this line</div>
				<div className="input-group">
					<input
						type="text"
						className="form-control font-monospace"
						aria-label="The line to copy"
						readOnly
						value={line}
						onFocus={(event) => {
							event.currentTarget.select();
						}}
					/>
					<button
						type="button"
						className="btn btn-primary"
						onClick={async () => {
							setCopied(await copyToClipboard(line));
						}}
					>
						{copied ? "Copied" : "Copy"}
					</button>
				</div>
			</li>
			<li className="list-group-item py-3">
				<div className="fw-bold mb-2">
					2. Open Google, paste it at the bottom and press Enter
				</div>
				<GoogleLink href="https://shell.cloud.google.com/?hl=en&show=terminal" />
				<div className="mt-2">
					Sign in with any Google account, and say yes if it asks to authorize.
					It takes about a minute.
				</div>
			</li>
			<li className="list-group-item py-3">
				<div className="fw-bold mb-2">3. Click the link it ends with</div>
				<input
					type="text"
					className="form-control"
					aria-label="The link it ends with"
					placeholder="Or paste it here"
					value={text}
					onChange={(event) => {
						setText(event.target.value);
						const config = unpackConfig(
							event.target.value.trim().split("#").at(-1)!,
						);
						if (config) {
							setLeagueHome(config);
							onReady(config);
						}
					}}
				/>
			</li>
		</ol>
	);
};

// The same by hand: five things to do on Google's pages, one at a time, each
// checked off when the project itself says it's done.
const ByHand = ({ onReady }: { onReady: (config: FirebaseConfig) => void }) => {
	const [config, setConfig] = useState(getHomeSettingUp);
	const [made, setMade] = useState(config !== undefined);
	const [pasted, setPasted] = useState("");
	const [problem, setProblem] = useState<string | undefined>();
	const [check, setCheck] = useState<HomeCheck | undefined>();
	const [copied, setCopied] = useState(false);

	const look = useEffectEvent(async () => {
		if (!config || document.visibilityState === "hidden") {
			return;
		}
		let now;
		try {
			now = await checkLeagueHome(config);
		} catch {
			// (No connection: asked again in a moment.)
			return;
		}
		if (!now.found) {
			setHomeSettingUp(undefined);
			setConfig(undefined);
			setCheck(undefined);
			setProblem("Google doesn't know that project. Copy its code again.");
			return;
		}
		setCheck(now);
		if (isHomeReady(now)) {
			setLeagueHome(config);
			onReady(config);
		}
	});

	useEffect(() => {
		if (!config) {
			return;
		}
		let stopped = false;
		let timer: ReturnType<typeof setTimeout> | undefined;
		const goOn = async () => {
			await look();
			if (!stopped) {
				timer = setTimeout(goOn, CHECK_EVERY_MS);
			}
		};
		void goOn();
		// (Back from Google's page: at once.)
		const back = () => {
			void look();
		};
		document.addEventListener("visibilitychange", back);
		return () => {
			stopped = true;
			clearTimeout(timer);
			document.removeEventListener("visibilitychange", back);
		};
	}, [config]);

	const paste = (text: string) => {
		setPasted(text);
		setProblem(undefined);
		if (text.trim() === "") {
			return;
		}
		const parsed = parseFirebaseConfig(text);
		if (!parsed.ok) {
			setProblem(
				parsed.isServiceAccount
					? parsed.error
					: "That isn't all of it. Copy the whole code Google shows.",
			);
			return;
		}
		setHomeSettingUp(parsed.config);
		setConfig(parsed.config);
		setPasted("");
	};

	const copyRules = async () => {
		try {
			const response = await fetch("/firestore.rules");
			if (!response.ok) {
				throw new Error(`HTTP error ${response.status}`);
			}
			setCopied(await copyToClipboard(await response.text()));
		} catch (error) {
			showNotification({ type: "error", text: error.message });
		}
	};

	const urls = consoleUrls(config?.projectId ?? "_");
	const done = [
		made || config !== undefined,
		config !== undefined,
		!!check?.database,
		!!check?.database && check.signIn,
		!!check && isHomeReady(check),
	];
	const current = done.indexOf(false);
	const step = (i: number, title: string, children: ReactNode) => (
		<Step number={i + 1} title={title} done={done[i]!} current={current === i}>
			{children}
		</Step>
	);

	return (
		<>
			<ol className="list-group">
				{step(
					0,
					"Make a project",
					<>
						<p>
							Click <b>Create a project</b> and call it anything. You don't need
							Gemini or Google Analytics.
						</p>
						<div className="d-flex gap-2">
							<GoogleLink href="https://console.firebase.google.com/" />
							<button
								type="button"
								className="btn btn-secondary"
								onClick={() => {
									setMade(true);
								}}
							>
								Done
							</button>
						</div>
					</>,
				)}
				{step(
					1,
					"Copy its code",
					<>
						<p>
							Under <b>Your apps</b>, click the web icon (<b>&lt;/&gt;</b>),
							type any name and click <b>Register app</b>. Copy the code it
							shows and paste it here.
						</p>
						<GoogleLink href="https://console.firebase.google.com/project/_/settings/general" />
						<textarea
							className="form-control mt-3"
							rows={3}
							spellCheck={false}
							aria-label="The code from Google"
							placeholder="const firebaseConfig = { … }"
							value={pasted}
							onChange={(event) => {
								paste(event.target.value);
							}}
						/>
						{problem ? <div className="text-danger mt-2">{problem}</div> : null}
					</>,
				)}
				{step(
					2,
					"Create its database",
					<>
						<p>
							Click <b>Create database</b>, keep what's already chosen, pick{" "}
							<b>Production mode</b> and click <b>Create</b>.
						</p>
						<GoogleLink href={urls.firestore} />
						<Waiting>Waiting for your database</Waiting>
					</>,
				)}
				{step(
					3,
					"Let your friends in",
					<>
						<p>
							Click <b>Get started</b>, then <b>Anonymous</b>. Turn it on and
							click <b>Save</b>.
						</p>
						<GoogleLink href={urls.auth} />
						<Waiting>Waiting for it to be on</Waiting>
					</>,
				)}
				{step(
					4,
					"Add the rules",
					<>
						<p>
							Copy the rules, put them in place of everything on Google's page
							and click <b>Publish</b>.
						</p>
						<div className="d-flex gap-2">
							<button
								type="button"
								className="btn btn-secondary"
								onClick={copyRules}
							>
								{copied ? "Copied" : "Copy rules"}
							</button>
							<GoogleLink href={urls.rules} />
						</div>
						<Waiting>Waiting for the rules</Waiting>
					</>,
				)}
			</ol>
			{config ? (
				<button
					type="button"
					className="btn btn-link p-0 mt-2 d-block"
					onClick={() => {
						setHomeSettingUp(undefined);
						setConfig(undefined);
						setCheck(undefined);
						setMade(false);
					}}
				>
					Start over
				</button>
			) : null}
		</>
	);
};

export const LeagueHomeSetup = ({
	onReady,
}: {
	onReady: (config: FirebaseConfig) => void;
}) => {
	const [byHand, setByHand] = useState(getHomeSettingUp() !== undefined);

	return (
		<>
			<p>
				Your online leagues are kept in your own Google account. It's free,
				needs no card, and you only do this once. Friends don't need any of it,
				just your link.
			</p>
			{byHand ? <ByHand onReady={onReady} /> : <OneLine onReady={onReady} />}
			<button
				type="button"
				className="btn btn-link p-0 mt-2 d-block"
				onClick={() => {
					setByHand(!byHand);
				}}
			>
				{byHand ? "Use the one-line setup" : "Set it up by hand"}
			</button>
		</>
	);
};
