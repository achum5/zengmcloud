import clsx from "clsx";
import { useEffect, useEffectEvent, useState, type ReactNode } from "react";
import { GAME_NAME } from "../../common/constants.ts";
import type { FirebaseConfig } from "../../common/firebaseConfig.ts";
import {
	consoleUrls,
	parseFirebaseConfig,
} from "../../common/parseFirebaseConfig.ts";
import { copyToClipboard } from "../util/copyToClipboard.ts";
import {
	checkLeagueHome,
	findLeagueHome,
	getHomeSettingUp,
	getHomeWay,
	getLeagueHome,
	isHomeReady,
	setHomeSettingUp,
	setHomeWay,
	setLeagueHome,
	type HomeCheck,
	type HomeWay,
} from "../util/leagueHome.ts";
import { showNotification } from "../util/showNotification.ts";

// While a step is being done on Google's page, this is how often the project
// is asked whether it is.
const CHECK_EVERY_MS = 5_000;

const GoogleLink = ({
	href,
	children = "Open Google",
}: {
	href: string;
	children?: ReactNode;
}) => (
	<a
		className="btn btn-primary"
		href={href}
		target="_blank"
		rel="noopener noreferrer"
	>
		{children}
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

// Google's terminal won't be pasted into on a phone, nor copied out of: there,
// the line is one to type, and so is what it ends with.
const isTyped = () => window.matchMedia("(pointer: coarse)").matches;

// Storage that is set up already, by its name or by the link its setup ended
// with.
const MyStorage = ({
	onReady,
}: {
	onReady: (config: FirebaseConfig) => void;
}) => {
	const [text, setText] = useState("");
	const [looking, setLooking] = useState(false);
	const [problem, setProblem] = useState<string | undefined>();

	const find = async (typed: string) => {
		setLooking(true);
		setProblem(undefined);
		try {
			const config = await findLeagueHome(typed);
			if (config) {
				setLeagueHome(config);
				onReady(config);
				return;
			}
			setProblem(
				"There's no online storage with that name. Check it letter by letter, or paste the link from when you set it up.",
			);
		} catch {
			setProblem("Couldn't reach Google. Try again.");
		}
		setLooking(false);
	};

	return (
		<form
			onSubmit={(event) => {
				event.preventDefault();
				void find(text);
			}}
		>
			<div className="input-group mt-2">
				<input
					type="text"
					className={clsx("form-control", { "is-invalid": problem })}
					aria-label="The name of your online storage, or its link"
					placeholder="bbgm-..."
					autoCapitalize="off"
					autoComplete="off"
					autoCorrect="off"
					spellCheck={false}
					value={text}
					onChange={(event) => {
						setText(event.target.value);
						setProblem(undefined);
						if (event.target.value.includes("~")) {
							void find(event.target.value);
						}
					}}
				/>
				<button
					type="submit"
					className="btn btn-primary"
					disabled={looking || text.trim() === ""}
				>
					Connect
				</button>
				{problem ? <div className="invalid-feedback">{problem}</div> : null}
			</div>
		</form>
	);
};

// What Google's page looks like, for somebody who has never seen one like it.
const Terminal = ({ children }: { children: ReactNode }) => (
	<pre
		className="bg-black text-white rounded p-2 mt-2 mb-0"
		style={{ fontSize: "0.8em", whiteSpace: "pre-wrap" }}
	>
		{children}
	</pre>
);

// The setup done by one line in the terminal Google gives everybody, in the
// browser (public/multiplayer_setup.py). It ends with the storage's name, and a
// link back to the game: opening that is all it takes, here or in another tab.
const OneLine = ({
	onReady,
}: {
	onReady: (config: FirebaseConfig) => void;
}) => {
	const site = location.origin;
	const [typed] = useState(isTyped);
	const line = typed
		? `curl ${site}/m|bash`
		: `python3 <(curl -fsSL ${site}/multiplayer_setup.py) ${site} ${placeNearby()}`;
	const [copied, setCopied] = useState(false);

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
		<>
			<p>
				This part looks more technical than it is. You{" "}
				{typed ? "type" : "paste"} one line on a page of Google's, and it does
				everything for you.
			</p>
			<ol className="ps-3">
				{typed ? (
					<li className="mb-4">
						This is the line you're going to type. Google's page doesn't let you
						paste on a phone, so it's a short one.
						<div className="mt-2 text-nowrap overflow-auto">
							<code className="fs-6">{line}</code>
						</div>
					</li>
				) : (
					<li className="mb-4">
						Copy this line.
						<div className="input-group mt-2">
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
								{copied ? "Copied!" : "Copy"}
							</button>
						</div>
					</li>
				)}
				<li className="mb-4">
					Open Google Cloud Shell and sign in with any Google account. The first
					time, it asks you to agree to its terms.
					<div className="my-2">
						<GoogleLink href="https://shell.cloud.google.com/?hl=en&show=terminal">
							Open Google Cloud Shell
						</GoogleLink>
					</div>
					After a moment you'll see a black screen that ends like this:
					<Terminal>you@cloudshell:~$</Terminal>
				</li>
				<li className="mb-4">
					{typed ? "Type" : "Paste"} the line there and press{" "}
					{typed ? "return" : "Enter"}. If Google asks you to authorize it,
					click Authorize. It takes about a minute. When it's finished, it tells
					you the name of your online storage:
					<Terminal>
						{
							"All done. Your online storage is ready. Its name is:\n\n    bbgm-a1b2c3d4e5"
						}
					</Terminal>
				</li>
				<li>
					{typed
						? "Come back here and type that name."
						: "Come back here and type that name, or click the link below it."}
					<MyStorage onReady={onReady} />
				</li>
			</ol>
		</>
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
	const [way, setWayHere] = useState(getHomeWay);
	const setWay = (to: HomeWay) => {
		setHomeWay(to);
		setWayHere(to);
	};
	const goTo = (to: HomeWay, text: string) => (
		<button
			type="button"
			className="btn btn-link p-0 d-block text-start mt-2"
			onClick={() => {
				setWay(to);
			}}
		>
			{text}
		</button>
	);

	if (way === "ask") {
		return (
			<>
				<p>
					{GAME_NAME} stores your leagues in your browser, not on a server.
					That's why it's free. But when friends play together, there has to be
					a copy online that everybody can reach, and that goes in your own
					Google account.
				</p>
				<p>
					It's free, you don't need a credit card, and you only have to do this
					once. Your friends don't have to do it at all.
				</p>
				<div className="d-flex flex-wrap gap-2">
					<button
						type="button"
						className="btn btn-primary"
						onClick={() => {
							setWay("line");
						}}
					>
						Set up online storage
					</button>
					<button
						type="button"
						className="btn btn-secondary"
						onClick={() => {
							setWay("elsewhere");
						}}
					>
						I already did, on another device
					</button>
				</div>
			</>
		);
	}

	if (way === "elsewhere") {
		return (
			<>
				<p>
					Then you don't have to do it again. This device just doesn't know
					about it yet.
				</p>
				<p>
					On the other device, go to Multiplayer and click "Start leagues from
					another device too". Send yourself the link you see there and open it
					here, or type the name of your online storage:
				</p>
				<MyStorage onReady={onReady} />
				{goTo("ask", "Go back")}
			</>
		);
	}

	return (
		<>
			{way === "hand" ? (
				<ByHand onReady={onReady} />
			) : (
				<OneLine onReady={onReady} />
			)}
			<div className="mt-3">
				{way === "hand"
					? goTo("line", "Do it with one line instead")
					: goTo("hand", "Not working? Set it up by hand instead")}
				{goTo("elsewhere", "I already did this on another device")}
			</div>
		</>
	);
};
