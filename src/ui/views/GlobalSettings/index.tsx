import { useState, type ChangeEvent, type SubmitEvent } from "react";
import useTitleBar from "../../hooks/useTitleBar.tsx";
import { helpers } from "../../util/helpers.ts";
import { showNotification } from "../../util/showNotification.ts";
import { toWorker } from "../../util/toWorker.ts";
import RealData from "./RealData.tsx";
import SoundPack from "./SoundPack.tsx";
import Storage from "./Storage.tsx";
import TableLayouts from "./TableLayouts.tsx";
import type { View } from "../../../common/types.ts";
import {
	DEFAULT_PHASE_CHANGE_REDIRECTS,
	PHASE,
	PHASE_TEXT,
} from "../../../common/constants.ts";
import { MoreLinks } from "../../components/MoreLinks.tsx";
import { useBlocker } from "../../hooks/useBlocker.ts";
import { HelpPopover } from "../../components/HelpPopover.tsx";
import {
	autoLevel,
	QUALITY_LEVELS,
	QUALITY_NAMES,
	qualityPick,
	setQuality,
	type QualityPick,
} from "../LiveGame/court3d/quality.ts";
import { safeLocalStorage } from "../../util/safeLocalStorage.ts";
import { local, localActions } from "../../util/local.ts";
import { meterHere, setMeter } from "../LiveGame/court3d/gpu/setting.ts";
import { SendLogButton } from "../../components/SendLogButton.tsx";
import { hasLog, logText } from "../LiveGame/court3d/runLog.ts";
import { filmTrial } from "../LiveGame/court3d/film/trial.ts";
import { moverTrial } from "../LiveGame/court3d/mover/trial.ts";
import { twoGames } from "../LiveGame/court3d/severalGames.ts";
import { coarseHere } from "../LiveGame/court3d/here.ts";
import {
	SOUND_SHOWN,
	setSound,
	setSoundVolume,
	soundHere,
	soundVolume,
} from "../LiveGame/court3d/sound/setting.ts";
import { sleepSound } from "../LiveGame/court3d/sound/context.ts";
import { reloadCardTemplates } from "../../util/cardTemplates.ts";
import { TRADING_CARDS_SHOWN } from "../../../common/tradingCardsShown.ts";

// THE 3D GAME'S LOG (runLog.ts), to send without opening a game: the last
// games on this device, a game that never got going among them.
const Court3DLog = () => {
	const [some] = useState(hasLog);
	if (!some) {
		return null;
	}
	return (
		<div className="col-sm-3 col-6 mb-3">
			<div className="form-label">3D Log</div>
			<SendLogButton
				name="3D log"
				text={logText}
				className="btn btn-secondary"
			/>
		</div>
	);
};

// How much the 3D asks of this device (see court3d/quality.ts).
const QualityField = ({
	value,
	onChange,
}: {
	value: QualityPick;
	onChange: (event: ChangeEvent<HTMLSelectElement>) => void;
}) => (
	<div className="col-sm-3 col-6 mb-3">
		<label
			className="form-label"
			htmlFor="options-quality"
			title="On this device"
		>
			3D Quality
		</label>{" "}
		<HelpPopover title="3D Quality">
			<p>
				Lower is lighter on this device. Only the picture changes, never the
				game.
			</p>
			<p>
				<b>Medium</b>: a plainer picture. Games are built when you open them,
				not ahead of time.
			</p>
			<p>
				<b>Low</b>: the arena and the fans are one soft picture. No 3D that
				starts by itself on other pages.
			</p>
			<p>
				<b>Ultra Low</b>: just the court and the players, at 30 frames a second.
			</p>
			<p className="mb-0">
				<b>Off</b>: games on the 2D court. Highlights you tap still play in 3D.
			</p>
		</HelpPopover>
		<select
			id="options-quality"
			className="form-select"
			onChange={onChange}
			value={value}
		>
			<option value="auto">Auto ({QUALITY_NAMES[autoLevel()]})</option>
			{QUALITY_LEVELS.map((level) => (
				<option key={level} value={level}>
					{QUALITY_NAMES[level]}
				</option>
			))}
		</select>
	</div>
);

// What of the 3D is on trial, on this device: men moving as men on film do
// (see film/setting.ts) - and on a phone two games at once (see
// severalGames.ts), by the log it is judged by. On or off as it is tapped.
const COURT_3D_TRIALS = [
	{
		id: "filmMovement",
		label: "3D Movement from Film (Test)",
		trial: filmTrial,
	},
	{
		id: "learnedMovement",
		label: "3D Learned Movement (Test)",
		trial: moverTrial,
	},
	{
		id: "twoGames",
		label: "Two 3D Games at Once (Test)",
		trial: twoGames,
		phones: true,
	},
];
const Court3DTrial = ({
	id,
	label,
	trial,
}: Omit<(typeof COURT_3D_TRIALS)[number], "phones">) => {
	const on = trial.use();
	return (
		<div className="col-sm-3 col-6 mb-3">
			<label
				className="form-label"
				htmlFor={`options-${id}`}
				title="On this device, from the next game opened"
			>
				{label}
			</label>
			<div className="form-switch d-flex ps-0 fs-3">
				<input
					id={`options-${id}`}
					type="checkbox"
					role="switch"
					className="form-check-input m-0"
					checked={on}
					onChange={(event) => {
						trial.set(event.target.checked);
					}}
				/>
			</div>
		</div>
	);
};
const Court3DTrials = () =>
	COURT_3D_TRIALS.filter(({ phones }) => !phones || coarseHere()).map(
		({ id, label, trial }) => (
			<Court3DTrial key={id} id={id} label={label} trial={trial} />
		),
	);

const GlobalSettings = (props: View<"globalSettings">) => {
	const [state, setState] = useState(() => {
		const themeLocalStorage = safeLocalStorage.getItem("theme");
		let theme: "dark" | "light" | "default";
		if (themeLocalStorage === "dark") {
			theme = "dark";
		} else if (themeLocalStorage === "light") {
			theme = "light";
		} else {
			theme = "default";
		}

		let units: "metric" | "us" | "default";
		if (props.units === "metric") {
			units = "metric";
		} else if (props.units === "us") {
			units = "us";
		} else {
			units = "default";
		}

		const fullNames = props.fullNames ? "always" : ("abbrev-small" as const);

		return {
			fullNames,
			depthChart: local.getState().showDepthChart ? "show" : ("hide" as const),
			frameRate: meterHere() ? "show" : ("hide" as const),
			gameSound: soundHere() ? "show" : ("hide" as const),
			quality: qualityPick(),
			gameVolume: String(Math.round(soundVolume() * 100)),
			phaseChangeRedirects: props.phaseChangeRedirects,
			cardTemplates: props.cardTemplates,
			tradingCards: props.tradingCards ? "show" : ("hide" as const),
			realPlayerPhotos: props.realPlayerPhotos,
			realTeamInfo: props.realTeamInfo,
			// The link Team Info was loaded from this time (null: edited by hand
			// since; undefined: as saved before).
			realTeamInfoURL: undefined as string | null | undefined,
			ownGameSimCutoffSeconds: String(props.ownGameSimCutoffSeconds),
			recapMaxPlayers: String(props.recapMaxPlayers),
			theme,
			units,
		};
	});

	const { setDirty } = useBlocker();

	const handleChange =
		(name: string) =>
		(
			event: ChangeEvent<
				HTMLInputElement | HTMLSelectElement | HTMLTextAreaElement
			>,
		) => {
			const value = event.target.value;
			setState((state2) => ({
				...state2,
				[name]: value,
				...(name === "realTeamInfo" ? { realTeamInfoURL: null } : {}),
			}));
			setDirty(true);
		};

	const handleLoad = (
		name: "realTeamInfo" | "realPlayerPhotos" | "cardTemplates",
		json: string,
		url?: string,
	) => {
		setState((state2) => ({
			...state2,
			[name]: json,
			...(name === "realTeamInfo" ? { realTeamInfoURL: url ?? null } : {}),
		}));
		setDirty(true);
	};

	const handleFormSubmit = async (event: SubmitEvent) => {
		event.preventDefault();

		if (state.theme === "default") {
			safeLocalStorage.removeItem("theme");
		} else {
			safeLocalStorage.setItem("theme", state.theme);
		}
		if (window.themeCSSLink) {
			window.themeCSSLink.href = window.getThemeFilename(window.getTheme());
		}

		// Device-local, like the color scheme above: saved straight to this browser
		// rather than sent to the worker with the options below. (Key plays -
		// on or off, their length, a close finish - are picked by the live
		// game.)
		localActions.setShowDepthChart(state.depthChart === "show");
		setMeter(state.frameRate === "show");
		setQuality(state.quality);
		setSoundVolume(Number(state.gameVolume) / 100);
		if (soundHere() !== (state.gameSound === "show")) {
			setSound(state.gameSound === "show");
			if (state.gameSound !== "show") {
				sleepSound();
			}
		}

		const units = state.units === "default" ? undefined : state.units;
		try {
			await toWorker("main", "updateOptions", {
				fullNames: state.fullNames === "always",
				phaseChangeRedirects: state.phaseChangeRedirects,
				cardTemplates: state.cardTemplates,
				tradingCards: state.tradingCards === "show",
				realPlayerPhotos: state.realPlayerPhotos,
				realTeamInfo: state.realTeamInfo,
				realTeamInfoURL: state.realTeamInfoURL,
				recapMaxPlayers: Number(state.recapMaxPlayers),
				ownGameSimCutoffSeconds: Number(state.ownGameSimCutoffSeconds),
				units,
			});
			reloadCardTemplates();
			showNotification({
				type: "success",
				text: "Settings successfully updated.",
			});
			setDirty(false);
		} catch (error) {
			showNotification({
				type: "error",
				text: error.message,
				persistent: true,
			});
		}
	};

	useTitleBar({ title: "Global Settings" });

	const phaseChangeRedirects = DEFAULT_PHASE_CHANGE_REDIRECTS.map((phase) => {
		let label;
		if (phase === PHASE.REGULAR_SEASON) {
			label = "Season preview, before regular season";
		} else if (phase === PHASE.DRAFT_LOTTERY) {
			label = "Season summary, after playoffs";
		} else {
			label = helpers.upperCaseFirstLetter(PHASE_TEXT[phase]);
		}

		return {
			phase,
			label,
			checked: state.phaseChangeRedirects.includes(phase),
		};
	});

	const showHide = (
		name: string,
		label: string,
		title?: string,
		labels: [string, string] = ["Show", "Hide"],
	) => (
		<div className="col-sm-3 col-6 mb-3">
			<label className="form-label" htmlFor={`options-${name}`} title={title}>
				{label}
			</label>
			<select
				id={`options-${name}`}
				className="form-select"
				onChange={handleChange(name)}
				value={
					state[
						name as "depthChart" | "frameRate" | "gameSound" | "tradingCards"
					]
				}
			>
				<option value="show">{labels[0]}</option>
				<option value="hide">{labels[1]}</option>
			</select>
		</div>
	);

	const numberField = (
		name: "recapMaxPlayers" | "ownGameSimCutoffSeconds",
		label: string,
		{
			min,
			max,
			step = 1,
			title,
		}: { min: number; max?: number; step?: number; title?: string },
	) => (
		<div className="col-sm-3 col-6 mb-3">
			<label className="form-label" htmlFor={`options-${name}`} title={title}>
				{label}
			</label>
			<input
				id={`options-${name}`}
				type="number"
				min={min}
				max={max}
				step={step}
				className="form-control"
				onChange={handleChange(name)}
				value={state[name]}
			/>
		</div>
	);

	return (
		<>
			<MoreLinks type="globalSettings" page="/settings" />

			<form onSubmit={handleFormSubmit}>
				<h2>Display</h2>
				<div className="row">
					<div className="col-sm-3 col-6 mb-3">
						<label className="form-label" htmlFor="options-color-scheme">
							Color Scheme
						</label>
						<select
							id="options-color-scheme"
							className="form-select"
							onChange={handleChange("theme")}
							value={state.theme}
						>
							<option value="default">Auto</option>
							<option value="light">Light</option>
							<option value="dark">Dark</option>
						</select>
					</div>
					<div className="col-sm-3 col-6 mb-3">
						<label className="form-label" htmlFor="options-units">
							Units
						</label>
						<select
							id="options-units"
							className="form-select"
							onChange={handleChange("units")}
							value={state.units}
						>
							<option value="default">Auto</option>
							<option value="us">US</option>
							<option value="metric">Metric</option>
						</select>
					</div>
					<div className="col-sm-3 col-6 mb-3">
						<label className="form-label" htmlFor="options-fullNames">
							Player Names
						</label>
						<select
							id="options-fullNames"
							className="form-select"
							onChange={handleChange("fullNames")}
							value={state.fullNames}
						>
							<option value="abbrev-small">
								Abbreviate first names and skills on small screens
							</option>
							<option value="always">Always show full names and skills</option>
						</select>
					</div>
					{__SPORT === "basketball"
						? showHide("depthChart", "Roster Depth Chart", "On this device")
						: null}
					<TableLayouts />
				</div>

				<h2>Games</h2>
				<div className="row">
					{__SPORT === "basketball" ? (
						<QualityField
							value={state.quality}
							onChange={handleChange("quality")}
						/>
					) : null}
					{numberField("ownGameSimCutoffSeconds", "Own Game Sim Cutoff (s)", {
						min: 0,
						title:
							"Multiplayer: seconds before a scheduled sim when you can't sim or watch your own game (0: off)",
					})}
					{__SPORT === "basketball"
						? showHide("frameRate", "3D Frame Rate", "On this device")
						: null}
					{__SPORT === "basketball" ? <Court3DLog /> : null}
					{__SPORT === "basketball" ? <Court3DTrials /> : null}
					{__SPORT === "basketball" && SOUND_SHOWN
						? showHide("gameSound", "Game Sound", "On this device", [
								"On",
								"Off",
							])
						: null}
					{__SPORT === "basketball" && SOUND_SHOWN ? (
						<div className="col-sm-3 col-6 mb-3">
							<label
								className="form-label"
								htmlFor="options-gameVolume"
								title="On this device"
							>
								Game Volume
							</label>
							<input
								id="options-gameVolume"
								type="range"
								min={0}
								max={100}
								step={5}
								className="form-range"
								disabled={state.gameSound !== "show"}
								onChange={handleChange("gameVolume")}
								value={state.gameVolume}
							/>
						</div>
					) : null}
					{__SPORT === "basketball" && SOUND_SHOWN ? <SoundPack /> : null}
				</div>

				<h2>AI Recaps</h2>
				<div className="row">
					{numberField("recapMaxPlayers", "Max Players", {
						min: 1,
						title:
							"Players per prompt for player recaps - lower it if replies come back cut off",
					})}
				</div>

				{__SPORT === "basketball" && TRADING_CARDS_SHOWN ? (
					<>
						<h2>Trading Cards</h2>
						<div className="row">
							{showHide("tradingCards", "Trading Cards", undefined, [
								"On",
								"Off",
							])}
							<div className="col-sm-9 col-12 mb-3">
								<label
									className="form-label"
									htmlFor="options-cardTemplates"
									title="One design or a list, used for the seasons each names (the defaults cover the rest), on this device"
								>
									Card Designs
								</label>
								<input
									type="file"
									accept=".json,application/json"
									aria-label="Load card designs file"
									className="form-control mb-2"
									onChange={async (event) => {
										const file = event.target.files?.[0];
										if (!file) {
											return;
										}
										try {
											const json = JSON.parse(await file.text());
											handleLoad(
												"cardTemplates",
												JSON.stringify(json, null, 2),
											);
										} catch {
											showNotification({
												type: "error",
												text: "That file is not valid JSON.",
											});
										}
									}}
								/>
								<textarea
									id="options-cardTemplates"
									className="form-control font-monospace"
									onChange={handleChange("cardTemplates")}
									value={state.cardTemplates}
									rows={6}
								/>
							</div>
						</div>
					</>
				) : null}

				<h2>Other</h2>
				<div className="row">
					<div
						className="col-sm-3 col-6 mb-3"
						role="group"
						aria-labelledby="options-phaseChangeRedirects"
					>
						<div className="form-label" id="options-phaseChangeRedirects">
							Auto UI Redirect{" "}
							<HelpPopover title="Auto UI Redirect">
								<p>
									At different points in the game, the UI automatically
									redirects to a page. For example, when the regular season
									ends, it automatically redirects to the playoff bracket. If
									you find that behavior annoying, you can disable it here.
								</p>
							</HelpPopover>
						</div>
						{phaseChangeRedirects.map(({ checked, label, phase }) => (
							<div key={phase} className="form-check">
								<input
									className="form-check-input"
									type="checkbox"
									id={`options-phaseChangeRedirects-${phase}`}
									checked={checked}
									onChange={() => {
										let phaseChangeRedirects;
										if (checked) {
											phaseChangeRedirects = state.phaseChangeRedirects.filter(
												(phase2) => phase2 !== phase,
											);
										} else {
											phaseChangeRedirects = [
												...state.phaseChangeRedirects,
												phase,
											];
										}

										setState({
											...state,
											phaseChangeRedirects,
										});
									}}
								/>
								<label
									className="form-check-label"
									htmlFor={`options-phaseChangeRedirects-${phase}`}
								>
									{label}
								</label>
							</div>
						))}
						<div className="mt-1">
							<button
								className="btn btn-link p-0"
								type="button"
								onClick={() => {
									setState({
										...state,
										phaseChangeRedirects: DEFAULT_PHASE_CHANGE_REDIRECTS,
									});
								}}
							>
								All
							</button>{" "}
							|{" "}
							<button
								className="btn btn-link p-0"
								type="button"
								onClick={() => {
									setState({
										...state,
										phaseChangeRedirects: [],
									});
								}}
							>
								None
							</button>
						</div>
					</div>
					<div className="col-sm-3 col-6 mb-3">
						<div className="form-label">Persistent Storage</div>
						<Storage />
					</div>
				</div>

				{__SPORT === "basketball" ? (
					<details className="mb-3">
						<summary className="h2">
							Team and Player Data for "Real Players" Leagues
						</summary>
						<RealData
							handleChange={handleChange}
							handleLoad={handleLoad}
							realPlayerPhotos={state.realPlayerPhotos}
							realTeamInfo={state.realTeamInfo}
						/>
					</details>
				) : null}

				<button className="btn btn-primary mt-3">Save global settings</button>
			</form>
		</>
	);
};

export default GlobalSettings;
