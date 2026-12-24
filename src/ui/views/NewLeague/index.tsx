import fastDeepEqual from "fast-deep-equal";
import { OverlayTrigger, Popover } from "react-bootstrap";
import { m, AnimatePresence } from "framer-motion";
import { refreshTeamInfoLink } from "../../util/refreshTeamInfoLink.ts";
import {
	Activity,
	useState,
	useReducer,
	useCallback,
	useEffect,
	useEffectEvent,
	useId,
} from "react";
import {
	DIFFICULTY,
	PHASE,
	PHASE_TEXT,
	DEFAULT_CONFS,
	DEFAULT_DIVS,
	REAL_PLAYERS_INFO,
	WEBSITE_ROOT,
	LEAGUE_DATABASE_VERSION,
} from "../../../common/constants.ts";
import { ActionButton } from "../../components/ActionButton.tsx";
import {
	LeagueFileUpload,
	type LeagueFileUploadOutput,
} from "../../components/LeagueFileUpload.tsx";
import useTitleBar from "../../hooks/useTitleBar.tsx";
import { helpers } from "../../util/helpers.ts";
import { showNotification } from "../../util/showNotification.ts";
import { toWorker } from "../../util/toWorker.ts";
import { useLocal } from "../../util/local.ts";
import type {
	View,
	RealTeamInfo,
	GetLeagueOptions,
	Div,
	Conf,
	Phase,
	NonEmptyArray,
} from "../../../common/types.ts";
import clsx from "clsx";
import {
	descriptions,
	settings as settingsInfo,
} from "../Settings/settings.tsx";
import LeagueMenu from "./LeagueMenu.tsx";
import LeaguePartPicker from "./LeaguePartPicker.tsx";
import type { LeagueInfo, NewLeagueTeam } from "./types.ts";
import CustomizeSettings from "./CustomizeSettings.tsx";
import CustomizeTeams, { makeTIDsSequential } from "./CustomizeTeams.tsx";
import type { BasicInfo } from "../../../worker/api/leagueFileUpload.ts";
import { SelectSeasonRange } from "./SelectSeasonRange.tsx";
import { getHashOption } from "./getHashOption.ts";
import { orderBy } from "../../../common/utils.ts";
import { analyticsEventLocal } from "../../../common/analyticsEventLocal.ts";
import { choice } from "../../../common/random.ts";
import { generateRoomCode, roomCodeWarning } from "../../../common/roomCode.ts";
import { decodeSyncInvite } from "../../../common/syncInvite.ts";
import { realContinents } from "../../../common/geographicCoordinates.ts";
import type {
	NewLeagueSettings,
	Settings,
} from "../../../worker/views/settings.ts";
import { analyticsEvent } from "../../util/analyticsEvent.ts";
import { ProgressBarText } from "../../components/ProgressBarText.tsx";
import { PopText } from "../../components/PopText.tsx";
import { NextPrevButtons } from "../../components/NextPrevButtons.tsx";
import { confirm } from "../../util/confirm.tsx";
import { safeLocalStorage } from "../../util/safeLocalStorage.ts";
import {
	clearStoredSync,
	setStoredSync,
} from "../../util/autoReconnectSync.ts";
import { realtimeUpdate } from "../../util/realtimeUpdate.ts";
import { applyRealTeamInfo } from "../../../common/applyRealTeamInfo.ts";
import { gameAttributesArrayToObject } from "../../../common/gameAttributesArrayToObject.ts";
import { unwrapGameAttribute } from "../../../common/unwrapGameAttribute.ts";

type Screen = "default" | "teams" | "settings";

const animationVariants = {
	visible: {
		x: 0,
		transition: { duration: 0.25, ease: "easeInOut" },
	},
	left: {
		x: "-100vw",
		transition: { duration: 0.25, ease: "easeInOut" },
	},
	right: {
		x: "100vw",
		transition: { duration: 0.25, ease: "easeInOut" },
	},
} as const;

export const applyRealTeamInfos = <
	T extends Parameters<typeof applyRealTeamInfo>[0] & {
		season?: number;
	},
>(
	teams: T[],
	realTeamInfo: RealTeamInfo | undefined,
	season: number | "inTeamObject" = new Date().getFullYear(),
): T[] => {
	if (!realTeamInfo) {
		return teams;
	}

	return teams.map((t) => {
		if (t.srID && realTeamInfo[t.srID]) {
			const t2 = helpers.deepCopy(t);

			let teamSeason;
			if (season === "inTeamObject") {
				teamSeason = t2.season;
				if (teamSeason === undefined) {
					throw new Error("Missing season");
				}
			} else {
				teamSeason = season;
			}

			applyRealTeamInfo(t2, realTeamInfo, teamSeason);

			return t2;
		}

		return t;
	});
};

const teamsDefault: NewLeagueTeam[] = helpers.addPopRank(
	helpers.getTeamsDefault(),
);

const initKeptKeys = ({
	newAllKeys,
	oldKeptKeys,
	oldAllKeys,
}: {
	newAllKeys: string[];
	oldKeptKeys?: string[];
	oldAllKeys?: string[];
}) => {
	const allKeys = newAllKeys.filter(
		(key) => key !== "version" && key !== "meta",
	);

	let keptKeys;
	if (!oldKeptKeys || !oldAllKeys) {
		keptKeys = allKeys;
	} else {
		// If any were unchecked before, keep them unchecked now
		keptKeys = allKeys.filter((key) => {
			if (!oldAllKeys.includes(key)) {
				return true;
			}

			return oldKeptKeys.includes(key);
		});
	}

	return {
		allKeys,
		keptKeys,
	};
};

const seasons: { key: string; value: string }[] = [];
if (REAL_PLAYERS_INFO) {
	for (
		let i = REAL_PLAYERS_INFO.MAX_SEASON;
		i >= REAL_PLAYERS_INFO.MIN_SEASON;
		i--
	) {
		seasons.push({
			key: String(i),
			value: String(i),
		});
	}
}

const legends = [
	{
		key: "all" as const,
		value: "All Time",
	},
	{
		key: "2020s" as const,
		value: "2020s",
	},
	{
		key: "2010s" as const,
		value: "2010s",
	},
	{
		key: "2000s" as const,
		value: "2000s",
	},
	{
		key: "1990s" as const,
		value: "1990s",
	},
	{
		key: "1980s" as const,
		value: "1980s",
	},
	{
		key: "1970s" as const,
		value: "1970s",
	},
	{
		key: "1960s" as const,
		value: "1960s",
	},
	{
		key: "1950s" as const,
		value: "1950s",
	},
];
type LegendKey = (typeof legends)[number]["key"];

const phases = [
	{
		key: PHASE.PRESEASON,
		value: helpers.upperCaseFirstLetter(PHASE_TEXT[PHASE.PRESEASON]),
	},
	{
		key: PHASE.PLAYOFFS,
		value: helpers.upperCaseFirstLetter(PHASE_TEXT[PHASE.PLAYOFFS]),
	},
	{
		key: PHASE.DRAFT_LOTTERY,
		value: helpers.upperCaseFirstLetter(PHASE_TEXT[PHASE.DRAFT_LOTTERY]),
	},
	{
		key: PHASE.DRAFT,
		value: helpers.upperCaseFirstLetter(PHASE_TEXT[PHASE.DRAFT]),
	},
	{
		key: PHASE.AFTER_DRAFT,
		value: helpers.upperCaseFirstLetter(PHASE_TEXT[PHASE.AFTER_DRAFT]),
	},
];

// Whose teams a random players league has: the game's made-up ones, or the
// real ones Global Settings' Team Info lists.
type TeamSource = "fake" | "real";
type LeagueTeams = Pick<State, "confs" | "divs" | "teams">;

const FAKE_TEAMS: LeagueTeams = {
	confs: DEFAULT_CONFS,
	divs: DEFAULT_DIVS,
	teams: teamsDefault,
};

type State = {
	creating: boolean;
	season: number;
	phase: Phase;
	name: string;

	// Many of the settings below only apply to some of these "customize" types, but store them all in the root of one big object so that switching between them remembers state.
	customize:
		| "default"
		| "custom-rosters"
		| "custom-url"
		| "legends"
		| "real"
		| "crossEra";

	// Why keep difficulty here, rather than just using settings.difficulty? Because then it won't get reset every time settings change (new league file, etc).
	difficulty: number;

	// No "keys" in BasicInfo because we don't use it for anything, so why fake it for situations it doesn't exist, like real players leagues
	basicInfo: Omit<BasicInfo, "keys"> | undefined;
	file: File | undefined;
	url: string | undefined;
	legend: LegendKey;
	loadingLeagueFile: boolean;
	teams: NewLeagueTeam[];
	confs: NonEmptyArray<Conf>;
	divs: NonEmptyArray<Div>;
	tid: number;

	// Only for random players leagues. The source not picked keeps its teams here, as they were customized.
	teamSource: TeamSource;
	otherTeams: LeagueTeams | undefined;

	pendingInitialLeagueInfo: boolean;
	allKeys: string[];
	keptKeys: string[];
	settings: NewLeagueSettings;

	// Settings the user changed in the Customize Settings screen. These are kept separate from settings, which come from the league source (defaults, league file, etc.) and get replaced whenever that changes. The overrides are applied on top of whatever the source provides.
	settingsOverrides: Partial<NewLeagueSettings>;
	rebuildAbbrevPending?: string;

	// League file URL from the page's URL hash, to prefill and load. Cleared once the user changes customize, so it doesn't get loaded again.
	initialURL: string | undefined;
};

type Action =
	| {
			type: "submit";
	  }
	| {
			type: "error";
	  }
	| {
			type: "clearLeagueFile";
			defaultSettings: State["settings"];
	  }
	| {
			type: "setCustomize";
			customize: State["customize"];
	  }
	| {
			type: "setSettings";
			settings: Settings;
	  }
	| {
			type: "resetCustomizedSettings";
	  }
	| {
			type: "setDifficulty";
			difficulty: string;
	  }
	| {
			type: "setPhase";
			phase: Phase;
	  }
	| {
			type: "setKeptKeys";
			keptKeys: string[];
	  }
	| {
			type: "setLegend";
			legend: LegendKey;
	  }
	| {
			type: "setName";
			name: string;
	  }
	| {
			type: "setSeason";
			season: number;
	  }
	| {
			type: "setTeams";
			teams: NewLeagueTeam[];
			confs: NonEmptyArray<Conf>;
			divs: NonEmptyArray<Div>;
	  }
	| {
			type: "setTeamSource";
			teamSource: TeamSource;
			// The source's own teams, for the first time it is picked
			leagueTeams: LeagueTeams;
	  }
	| {
			type: "setTeamsCrossEra";
			teams: NewLeagueTeam[];
			confs: NonEmptyArray<Conf>;
			divs: NonEmptyArray<Div>;
			defaultSettings: State["settings"];
	  }
	| {
			type: "setTid";
			tid: number;
	  }
	| {
			type: "loadingLeagueFile";
	  }
	| {
			type: "newLeagueFile";
			importing: boolean;
			basicInfo: BasicInfo;
			file: File | undefined;
			url: string | undefined;
			teams: NewLeagueTeam[];
			defaultSettings: State["settings"];
	  }
	| {
			type: "newLeagueInfo";
			allKeys: string[];
			teams: NewLeagueTeam[];
			gameAttributes: Record<string, unknown>;
			defaultSettings: State["settings"];
			startingSeason: number;
	  };

const getTeamRegionName = (teams: NewLeagueTeam[], tid: number) => {
	const t = teams.find((t) => t.tid === tid);
	if (!t) {
		return "";
	}
	return `${t.region} ${t.name}`;
};

const getNewTid = (prevTeamRegionName: string, newTeams: NewLeagueTeam[]) => {
	const newTeamsSorted = orderBy(
		newTeams.filter((t) => !t.disabled),
		["region", "name"],
	);

	// First look for exact match
	let closestNewTeam = newTeamsSorted.find(
		(t) => prevTeamRegionName === `${t.region} ${t.name}`,
	);

	// Second look for exact region match
	if (!closestNewTeam) {
		closestNewTeam = newTeamsSorted.find((t) =>
			prevTeamRegionName.startsWith(t.region),
		);
	}

	// Fallback, just get me something close
	if (!closestNewTeam) {
		closestNewTeam = newTeamsSorted.find(
			(t) => prevTeamRegionName <= `${t.region} ${t.name}`,
		);
	}

	return closestNewTeam ? closestNewTeam.tid : newTeams.length - 1;
};

const getSettingsFromGameAttributes = (
	gameAttributes: Record<string, unknown> | undefined,
	defaultSettings: State["settings"],
) => {
	const newSettings = helpers.deepCopy(defaultSettings);

	if (gameAttributes) {
		for (const key of helpers.keys(newSettings)) {
			if (
				key === "noStartingInjuries" ||
				key === "randomization" ||
				key === "realStats" ||
				key === "giveMeWorstRoster"
			) {
				continue;
			}

			const value = unwrapGameAttribute(gameAttributes, key);
			if (value !== undefined) {
				if (key === "repeatSeason") {
					newSettings[key] = (value as any)?.type;
				} else {
					(newSettings[key] as any) = value;
				}
			}
		}
	}

	return newSettings;
};

// The settings from the league source, with anything the user customized on top
const getEffectiveSettings = (
	state: Pick<State, "settings" | "settingsOverrides">,
): NewLeagueSettings => ({
	...state.settings,
	...state.settingsOverrides,
});

// Customized settings that actually differ from what the league source provides
const getCustomizedSettingKeys = (
	state: Pick<State, "settings" | "settingsOverrides">,
) => {
	return helpers
		.keys(state.settingsOverrides)
		.filter(
			(key) =>
				!fastDeepEqual(state.settingsOverrides[key], state.settings[key]),
		);
};

const reducer = (state: State, action: Action): State => {
	switch (action.type) {
		case "submit":
			return {
				...state,
				creating: true,
			};

		case "error":
			return {
				...state,
				creating: false,
			};

		case "clearLeagueFile":
			return {
				...state,
				basicInfo: undefined,
				file: undefined,
				url: undefined,
				loadingLeagueFile: false,
				allKeys: [],
				keptKeys: [],
				settings: {
					// This is to reset the randomization setting, which is changed for legends and cross-era leagues
					...action.defaultSettings,
				},
				...FAKE_TEAMS,
				tid: getNewTid(getTeamRegionName(state.teams, state.tid), teamsDefault),
				teamSource: "fake",
				otherTeams: undefined,
			};

		case "setCustomize": {
			const allKeys =
				action.customize === "default" || action.customize === "crossEra"
					? []
					: state.allKeys;
			return {
				...state,
				customize: action.customize,
				allKeys,
				initialURL: undefined,
			};
		}

		case "setSettings": {
			const { settings: newSettings } = action;

			// Only remember what the user actually changed, so everything else keeps following the league source
			const currentSettings = getEffectiveSettings(state);
			const settingsOverrides = { ...state.settingsOverrides };
			for (const key of helpers.keys(state.settings)) {
				// Difficulty is stored separately in state, and the form leaves out settings that are hidden for this type of league
				if (key === "difficulty" || !Object.hasOwn(newSettings, key)) {
					continue;
				}

				if (!fastDeepEqual(newSettings[key], currentSettings[key])) {
					(settingsOverrides[key] as any) = newSettings[key];
				}
			}

			return {
				...state,
				settingsOverrides,
				difficulty: newSettings.difficulty,
			};
		}

		case "resetCustomizedSettings":
			// Difficulty is not included, it has its own control on the main screen
			return {
				...state,
				settingsOverrides: {},
			};

		case "setDifficulty":
			return {
				...state,
				difficulty: helpers.localeParseFloat(action.difficulty),
			};

		case "setPhase":
			return {
				...state,
				phase: action.phase,
			};

		case "setKeptKeys":
			return {
				...state,
				keptKeys: action.keptKeys,
			};

		case "setLegend": {
			return {
				...state,
				legend: action.legend,
			};
		}

		case "setName":
			return {
				...state,
				name: action.name,
			};

		case "setSeason":
			return {
				...state,
				season: action.season,
			};

		case "setTeams": {
			const prevTeamRegionName = getTeamRegionName(state.teams, state.tid);

			return {
				...state,
				confs: action.confs,
				divs: action.divs,
				teams: action.teams,
				tid: getNewTid(prevTeamRegionName, action.teams),
			};
		}

		case "setTeamSource": {
			if (
				state.customize !== "default" ||
				state.teamSource === action.teamSource
			) {
				return state;
			}

			const { confs, divs, teams } = state;
			const leagueTeams = state.otherTeams ?? action.leagueTeams;

			return {
				...state,
				...leagueTeams,
				tid: getNewTid(getTeamRegionName(teams, state.tid), leagueTeams.teams),
				teamSource: action.teamSource,
				otherTeams: { confs, divs, teams },
			};
		}

		case "setTeamsCrossEra": {
			const prevTeamRegionName = getTeamRegionName(state.teams, state.tid);

			const settings = {
				...action.defaultSettings,
			};

			// What we want - change the default randomization value from "none" to "debuts". This mostly does that, unless the user has specified "none" in the global default settings, in which case we can't distinguish that from nothing being selected. Probably nobody will notice the difference. Using "debuts" rather than "debutsKeepCurrent" because really they're the same in this context (meaningless not to keep current players) so only "debuts" is exposed in the settings UI.
			if (settings.randomization === "none") {
				settings.randomization = "debuts";
			}

			return {
				...state,
				confs: action.confs,
				divs: action.divs,
				teams: action.teams,
				tid: getNewTid(prevTeamRegionName, action.teams),
				loadingLeagueFile: false,
				pendingInitialLeagueInfo: false,
				settings,
			};
		}

		case "setTid": {
			const t = state.teams.find((t) => t.tid === action.tid);
			const tid = t ? t.tid : state.teams.length > 0 ? state.teams[0]!.tid : 0;

			return {
				...state,
				tid,
			};
		}

		case "loadingLeagueFile":
			return {
				...state,
				loadingLeagueFile: true,
			};

		case "newLeagueFile": {
			const prevTeamRegionName = getTeamRegionName(state.teams, state.tid);

			const { allKeys, keptKeys } = initKeptKeys({
				newAllKeys: Array.from(action.basicInfo.keys),
				oldKeptKeys: state.keptKeys,
				oldAllKeys: state.allKeys,
			});

			let confs = DEFAULT_CONFS;
			let divs = DEFAULT_DIVS;

			const newSettings = getSettingsFromGameAttributes(
				action.basicInfo.gameAttributes,
				action.defaultSettings,
			);

			if (action.basicInfo.gameAttributes) {
				if (action.basicInfo.gameAttributes.confs) {
					confs = unwrapGameAttribute(action.basicInfo.gameAttributes, "confs");
				}
				if (action.basicInfo.gameAttributes.divs) {
					divs = unwrapGameAttribute(action.basicInfo.gameAttributes, "divs");
				}
			}

			const updatedState: State = {
				...state,
				loadingLeagueFile: false,
				basicInfo: action.basicInfo,
				file: action.file,
				url: action.url,
				allKeys,
				keptKeys,
				confs,
				divs,
				teams: action.teams.filter((t) => !t.disabled),
				tid: getNewTid(prevTeamRegionName, action.teams),
				settings: newSettings,
			};

			// Update name only if we're creating a new league (not importing) and it's a meaningful name (not default League N)
			if (
				action.basicInfo.name &&
				!action.importing &&
				!action.basicInfo.name.match(/^League \d+$/)
			) {
				updatedState.name = action.basicInfo.name;
			}

			return updatedState;
		}

		case "newLeagueInfo": {
			let prevTeamRegionName = getTeamRegionName(state.teams, state.tid);
			if (state.pendingInitialLeagueInfo) {
				const fromLocalStorage = safeLocalStorage.getItem("prevTeamRegionName");
				if (fromLocalStorage !== null) {
					prevTeamRegionName = fromLocalStorage;
				}
			}

			const { allKeys, keptKeys } = initKeptKeys({
				newAllKeys: action.allKeys,
				oldKeptKeys: state.keptKeys,
				oldAllKeys: state.allKeys,
			});

			const newSettings = getSettingsFromGameAttributes(
				action.gameAttributes,
				action.defaultSettings,
			);

			const confs = unwrapGameAttribute(action.gameAttributes, "confs");
			const divs = unwrapGameAttribute(action.gameAttributes, "divs");

			let tid;
			if (state.rebuildAbbrevPending) {
				const t = action.teams.find(
					(t) => t.srID === state.rebuildAbbrevPending,
				);
				if (t) {
					tid = t.tid;
				}
			}
			if (tid === undefined) {
				tid = getNewTid(prevTeamRegionName, action.teams);
			}

			return {
				...state,
				loadingLeagueFile: false,
				basicInfo: {
					gameAttributes: action.gameAttributes,
					maxGid: -1,
					hasRookieContracts: true,
					startingSeason: action.startingSeason,
					teams: action.teams,
					version: LEAGUE_DATABASE_VERSION,
				},
				file: undefined,
				url: undefined,
				allKeys,
				keptKeys,
				confs,
				divs,
				teams: action.teams,
				tid,
				pendingInitialLeagueInfo: false,
				settings: newSettings,
				rebuildAbbrevPending: undefined,
			};
		}

		default:
			throw new Error();
	}
};

type NewLeagueSchool = NonNullable<View<"newLeague">["schools"]>[number];

// The school the user coaches: the college page's, and the pro page's with
// its College switch on (there None, every school the computer's).
const SchoolPicker = ({
	allowNone,
	label,
	onChange,
	schools,
	sid,
}: {
	allowNone: boolean;
	label: string;
	onChange: (sid: number) => void;
	schools: NewLeagueSchool[];
	// -1: none.
	sid: number;
}) => {
	const sortedSchools = orderBy(schools, ["region", "name"]);
	const school = schools.find((s) => s.sid === sid);
	return (
		<div className="mb-3">
			<label htmlFor="new-league-school" className="form-label me-2">
				{label}
			</label>
			{allowNone ? null : (
				<NextPrevButtons
					currentItem={school}
					items={sortedSchools}
					onChange={(s) => {
						onChange(s.sid);
					}}
				/>
			)}
			<div className="input-group mb-1">
				<select
					id="new-league-school"
					className="form-select"
					value={sid}
					onChange={(event) => {
						onChange(Number.parseInt(event.target.value));
					}}
				>
					{allowNone ? <option value={-1}>None</option> : null}
					{sortedSchools.map((s) => (
						<option key={s.sid} value={s.sid}>
							{s.region} {s.name}
						</option>
					))}
				</select>
				<button
					className="btn btn-light-bordered"
					type="button"
					onClick={() => {
						onChange(choice(schools).sid);
					}}
				>
					Random
				</button>
			</div>
			{school ? (
				<span className="text-body-secondary">
					Conference: {school.conf}
					<br />
					Prestige: {school.prestige} (#{school.prestigeRank})
				</span>
			) : null}
		</div>
	);
};

const NewLeague = (props: View<"newLeague">) => {
	// Global Settings' Team Info as its link has it now, before the league is
	// made with it (its create waits for this).
	useEffect(() => {
		void refreshTeamInfoLink(true);
	}, []);
	const [startingSeason, setStartingSeason] = useState(
		String(new Date().getFullYear()),
	);
	// Multiplayer room to join right after this league is created/imported.
	// Blank = single-player. Deciding this HERE (rather than inheriting whatever
	// session a previous file on this device had) is what keeps one device's
	// multiple league files from ever cross-connecting to the wrong room.
	const [roomCode, setRoomCode] = useState("");
	const [roomIsHost, setRoomIsHost] = useState(false);
	// Creating the room here versus joining one someone else made. It decides
	// two things the user cannot change afterwards - who sims, and which sync
	// engine the room runs - so it has to be asked, not inferred from whether
	// the code happens to exist yet.
	const [roomMode, setRoomMode] = useState<"none" | "create" | "join">("none");
	const [currentScreen, setCurrentScreen] = useState<Screen>("default");

	// The main screen stays mounted (but hidden) while another screen is open, so nothing on it gets reset. It is only hidden after it finishes sliding out, hence this tracking which screen it was hidden for.
	const [mainScreenHiddenFor, setMainScreenHiddenFor] = useState<
		Screen | undefined
	>();
	const onMainScreen = currentScreen === "default";
	const mainScreenHidden =
		!onMainScreen && mainScreenHiddenFor === currentScreen;

	const leagueCreationID = useId();
	const { leagueCreation, leagueCreationPercent } = useLocal([
		"leagueCreation",
		"leagueCreationPercent",
	]);

	const importing = props.lid !== undefined;

	const [state, dispatch] = useReducer(
		reducer,
		props,
		(props: View<"newLeague">): State => {
			const hashOption = getHashOption();
			const initialURL =
				hashOption?.type === "url" && props.type === "custom" && !importing
					? hashOption.url
					: undefined;

			let customize: State["customize"] = "default";
			if (importing) {
				customize = "custom-rosters";
			}
			if (
				props.type === "real" ||
				props.type === "legends" ||
				props.type === "crossEra"
			) {
				customize = props.type;
			}
			if (initialURL !== undefined) {
				customize = "custom-url";
			}

			const basicInfo = undefined;

			const teams = teamsDefault;

			let prevTeamRegionName = safeLocalStorage.getItem("prevTeamRegionName");
			if (prevTeamRegionName === null) {
				prevTeamRegionName = "";
			}

			let season;
			let phase: Phase;
			const rebuildInfo =
				hashOption?.type === "rebuild" ? hashOption : undefined;
			if (rebuildInfo) {
				season = rebuildInfo.season;
				phase = PHASE.PRESEASON;
				// Can't set tid yet because we haven't loaded teams for this season - do it later with rebuildAbbrevPending
			} else {
				season = Number.parseInt(safeLocalStorage.getItem("prevSeason") ?? "");
				if (Number.isNaN(season)) {
					season = REAL_PLAYERS_INFO?.MAX_SEASON ?? new Date().getFullYear();
				}
				phase = Number.parseInt(
					safeLocalStorage.getItem("prevPhase") ?? "",
				) as any;
				if (Number.isNaN(phase)) {
					phase = PHASE.PRESEASON;
				}
			}

			let settings;
			if (hashOption?.type === "gender") {
				settings = {
					...props.defaultSettings,
					gender: hashOption.gender,
				};
			} else {
				settings = props.defaultSettings;
			}

			const { allKeys, keptKeys } = initKeptKeys({
				newAllKeys: [],
			});

			return {
				creating: false,
				customize,
				season,
				legend: "all",
				difficulty: props.difficulty ?? DIFFICULTY.Normal,
				phase,
				name: props.name,
				basicInfo,
				file: undefined,
				url: undefined,
				loadingLeagueFile: false,
				...FAKE_TEAMS,
				tid: getNewTid(prevTeamRegionName, teams),
				teamSource: "fake",
				otherTeams: undefined,
				pendingInitialLeagueInfo: true,
				allKeys,
				keptKeys,
				settings,
				settingsOverrides: {},
				rebuildAbbrevPending: rebuildInfo?.abbrev,
				initialURL,
			};
		},
	);

	// The college page: the school the user coaches, and his pro team, if any
	// (none: every pro team is the computer's, spectator mode).
	const college = props.type === "college";
	const schools = props.schools ?? [];
	const [sid, setSid] = useState(() => {
		const prev = Number(safeLocalStorage.getItem("prevSchoolSid"));
		return schools.some((s) => s.sid === prev)
			? prev
			: schools.length > 0
				? choice(schools).sid
				: 0;
	});
	const [proTeam, setProTeam] = useState(false);
	// The pro page's College switch: the league gets the college level too,
	// and the user coaches a school if he picks one (-1: none). Random, real
	// and legends leagues, which start in a preseason, when schools arrive.
	const [collegeOn, setCollegeOn] = useState(false);
	const [proPageSid, setProPageSid] = useState(-1);
	const collegeChoice =
		!college &&
		!importing &&
		schools.length > 0 &&
		(state.customize === "default" ||
			state.customize === "real" ||
			state.customize === "legends");
	const collegeLeague = college || (collegeChoice && collegeOn);
	// With college on, the pro team can be None: every pro team the
	// computer's (spectator mode), like the college page's default.
	const [proNone, setProNone] = useState(false);
	const noProTeam = college ? !proTeam : collegeLeague && proNone;
	// (Real players with college start in the preseason, when the schools
	// arrive.)
	const realPhase = collegeLeague ? PHASE.PRESEASON : state.phase;

	let title: string;
	if (importing) {
		title = "Import League";
	} else if (props.type === "custom") {
		title = REAL_PLAYERS_INFO ? "New Custom League" : "New League";
	} else if (props.type === "random") {
		title = "New Random Players League";
	} else if (props.type === "legends") {
		title = "New Legends League";
	} else if (props.type === "crossEra") {
		title = "New Cross-Era League";
	} else if (props.type === "college") {
		title = "New College League";
	} else {
		title = "New Real Players League";
	}

	const effectiveSettings = getEffectiveSettings(state);
	const customizedSettingNames = getCustomizedSettingKeys(state).map(
		(key) => settingsInfo.find((setting) => setting.key === key)?.name ?? key,
	);

	const keptKeysIsAvailable = state.allKeys.length > 0;
	const displayedTeams =
		!keptKeysIsAvailable || state.keptKeys.includes("teams")
			? state.teams
			: teamsDefault;

	const createLeague = async (settingsOverride?: State["settings"]) => {
		if (importing) {
			const result = await confirm(
				`Are you sure you want to import this league? All the data currently in "${props.name}" will be overwritten.`,
				{
					okText: title,
				},
			);
			if (!result) {
				return;
			}
		}

		// (Before the league is made: an invite that can't be read makes none.)
		let room: ReturnType<typeof decodeSyncInvite> | undefined;
		if (roomMode !== "none" && roomCode.trim() !== "") {
			try {
				room = decodeSyncInvite(roomCode);
			} catch (error) {
				showNotification({
					type: "error",
					text: error.message,
				});
				return;
			}
		}

		dispatch({
			type: "submit",
		});

		// If no settingsOverride, then use difficulty from state, since user may have selected a new value
		const settings0 = settingsOverride ?? {
			...effectiveSettings,
			difficulty: state.difficulty,
		};
		const settings = noProTeam ? { ...settings0, spectator: true } : settings0;

		const actualShuffleRosters = state.keptKeys.includes("players")
			? settings.randomization === "shuffle"
			: false;

		const startingSeasonFromInput =
			state.customize === "default" || state.customize === "crossEra"
				? startingSeason
				: undefined;

		try {
			let getLeagueOptions: GetLeagueOptions | undefined;
			if (state.customize === "real") {
				getLeagueOptions = {
					type: "real",
					season: state.season,
					phase: realPhase,
					randomDebuts:
						settings.randomization === "debuts" ||
						settings.randomization === "debutsKeepCurrent" ||
						settings.randomization === "debutsForever" ||
						settings.randomization === "debutsForeverKeepCurrent",
					randomDebutsKeepCurrent:
						settings.randomization === "debutsKeepCurrent" ||
						settings.randomization === "debutsForeverKeepCurrent",
					realDraftRatings: settings.realDraftRatings,
					realStats: settings.realStats,
					includePlayers: state.keptKeys.includes("players"),
				};
			} else if (state.customize === "legends") {
				getLeagueOptions = {
					type: "legends",
					decade: state.legend,
				};
			}

			const teamRegionName = getTeamRegionName(state.teams, state.tid);
			safeLocalStorage.setItem("prevTeamRegionName", teamRegionName);
			if (state.customize === "real") {
				safeLocalStorage.setItem("prevSeason", String(state.season));
				if (!collegeLeague) {
					safeLocalStorage.setItem("prevPhase", String(state.phase));
				}
			}

			// If undefined, it's random players, so make this true to not trigger this logic downstream
			const hasRookieContracts = state.basicInfo?.hasRookieContracts ?? true;

			const lid = await toWorker("main", "createLeague", {
				name: state.name,
				tid: state.tid,
				file: state.file,
				url: state.url,
				keptKeys: state.keptKeys,
				shuffleRosters: actualShuffleRosters,
				importLid: props.lid,
				getLeagueOptions,
				startingSeasonFromInput,
				confs: state.confs,
				divs: state.divs,
				teamsFromInput: displayedTeams,
				settings,
				fromFile: {
					gameAttributes: state.basicInfo?.gameAttributes,
					maxGid: state.basicInfo?.maxGid,
					hasRookieContracts,
					hasSyncCheckpoint: !!state.basicInfo?.meta?.syncCheckpoint,
					startingSeason: state.basicInfo?.startingSeason,
					teams: state.basicInfo?.teams,
					version: state.basicInfo?.version,
				},
				leagueCreationID,
				collegeLevel: collegeLeague,
				collegeSid: college
					? sid
					: collegeLeague && proPageSid >= 0
						? proPageSid
						: undefined,
			});
			if (college) {
				safeLocalStorage.setItem("prevSchoolSid", String(sid));
			}

			// This lid's sync destiny is decided HERE, explicitly. A room code joins
			// that room once the league loads (pendingJoin marks it as an explicit,
			// binding-capable join); blank scrubs any stored session a previous file
			// with this (possibly recycled) lid left behind.
			if (room) {
				setStoredSync(lid, {
					code: room.code,
					// An invite names the project its room is in.
					firebaseConfig: room.config,
					commissionerKey: room.commissionerKey,
					// Whoever creates the room runs it; a joiner only sims if they
					// said so.
					isHost: roomMode === "create" ? true : roomIsHost,
					pendingJoin: true,
					// Only the device that CREATES the room picks the engine - an
					// existing room keeps whatever it was made with.
				});
			} else {
				clearStoredSync(lid);
			}

			let type: string = state.customize;
			if (type === "real") {
				type = String(state.season);
			}
			if (type === "legends") {
				type = String(state.legend);
			}
			analyticsEvent("new_league", {
				league_type: type,
				team: teamRegionName,
				league_id: lid,
			});
			if (window.enableLogging) {
				analyticsEventLocal("new_league");
			}

			realtimeUpdate([], `/l/${lid}`);
		} catch (error) {
			dispatch({
				type: "error",
			});
			console.log(error);
			showNotification({
				type: "error",
				text: error.message,
				persistent: true,
			});
		}
	};

	const handleNewLeagueFile = (output: Error | LeagueFileUploadOutput) => {
		// Rather than instanceof Error, use Error.isError when possible - Chrome 134, Firefox 138, Safari ?
		if (output instanceof Error) {
			dispatch({
				type: "clearLeagueFile",
				defaultSettings: props.defaultSettings,
			});
			return;
		}

		const { basicInfo, file, url } = output;

		let newTeams = helpers.deepCopy(basicInfo.teams);
		if (newTeams) {
			for (const t of newTeams) {
				// Is pop hidden in season, like in manageTeams import?
				if (!Object.hasOwn(t, "pop") && t.seasons && t.seasons.length > 0) {
					t.pop = t.seasons.at(-1).pop;
				}

				// God, I hate being permissive...
				if (typeof t.pop !== "number") {
					t.pop = helpers.localeParseFloat(t.pop);
				}
				if (Number.isNaN(t.pop)) {
					t.pop = 1;
				}

				t.pop = helpers.localeParseFloat(t.pop.toFixed(2));
			}

			newTeams = helpers.addPopRank(newTeams);
		} else {
			newTeams = teamsDefault;
		}

		if (basicInfo.gameAttributes) {
			if (Array.isArray(basicInfo.gameAttributes)) {
				basicInfo.gameAttributes = gameAttributesArrayToObject(
					basicInfo.gameAttributes,
				);
			}
		}

		dispatch({
			type: "newLeagueFile",
			importing,
			basicInfo,
			file,
			url,
			teams: applyRealTeamInfos(
				newTeams,
				props.realTeamInfo,
				basicInfo.startingSeason,
			),
			defaultSettings: props.defaultSettings,
		});

		// Need to update team and difficulty dropdowns?
		if (basicInfo.gameAttributes) {
			if (basicInfo.gameAttributes.userTid !== undefined) {
				let tid = basicInfo.gameAttributes.userTid;
				if (Array.isArray(tid) && tid.length > 0) {
					tid = tid.at(-1).value;
				}
				if (typeof tid === "number" && !Number.isNaN(tid)) {
					dispatch({ type: "setTid", tid });
				}
			}

			const difficulty = basicInfo.gameAttributes.difficulty;
			if (typeof difficulty === "number" && !Number.isNaN(difficulty)) {
				dispatch({ type: "setDifficulty", difficulty: String(difficulty) });
			}
		}
	};

	const handleNewLeagueInfo = useCallback(
		(
			leagueInfo: LeagueInfo & {
				randomization?: "debuts";
			},
		) => {
			const newTeams = helpers.addPopRank(helpers.deepCopy(leagueInfo.teams));

			dispatch({
				type: "newLeagueInfo",
				allKeys: leagueInfo.stores,
				teams: applyRealTeamInfos(
					newTeams,
					props.realTeamInfo,
					leagueInfo.startingSeason,
				),
				gameAttributes: leagueInfo.gameAttributes,
				defaultSettings:
					leagueInfo.randomization === undefined
						? props.defaultSettings
						: {
								...props.defaultSettings,
								randomization: leagueInfo.randomization,
							},
				startingSeason: leagueInfo.startingSeason,
			});
		},
		[props.defaultSettings, props.realTeamInfo],
	);

	const [showSeasonRange, setShowSeasonRange] = useState(false);
	const [seasonCrossEraStart, setSeasonCrossEraStart] = useState(
		REAL_PLAYERS_INFO?.MIN_SEASON ?? 0,
	);
	const [seasonCrossEraEnd, setSeasonCrossEraEnd] = useState(
		REAL_PLAYERS_INFO?.MAX_SEASON ?? 0,
	);
	const seasonRange: [number, number] = [
		seasonCrossEraStart,
		seasonCrossEraEnd,
	];

	const generateCrossEraTeams = async () => {
		dispatch({ type: "loadingLeagueFile" });

		const response = await toWorker("main", "getRandomTeams", {
			divInfo: {
				type: "autoSeasonRange",
			},
			populationFactor: "random",
			real: true,
			continents: realContinents,
			seasonRange,
		});

		if (typeof response === "string") {
			throw new Error(`Error randomizing teams: ${response}`);
		} else {
			const newTeams = applyRealTeamInfos(
				makeTIDsSequential({ teams: response.teams, rewriteTids: true }),
				props.realTeamInfo,
				"inTeamObject",
			);

			dispatch({
				type: "setTeamsCrossEra",
				confs: response.confs,
				divs: response.divs,
				teams: helpers.addPopRank(newTeams),
				defaultSettings: props.defaultSettings,
			});
		}
	};

	const generateInitialCrossEraTeams = useEffectEvent(() => {
		if (state.customize === "crossEra") {
			generateCrossEraTeams();
		}
	});

	// This handles initial load
	useEffect(() => {
		generateInitialCrossEraTeams();
	}, []);

	// With Team Info listing the real teams, a random players league (and the
	// college page's pro side) can have today's real teams in their real
	// looks, in place of the made-up ones.
	const teamSourceChoice =
		!!REAL_PLAYERS_INFO &&
		!importing &&
		state.customize === "default" &&
		!!props.realTeamInfo &&
		Object.keys(props.realTeamInfo).length > 0;
	const [realTeams, setRealTeams] = useState<LeagueTeams | undefined>();
	const [loadingRealTeams, setLoadingRealTeams] = useState(false);

	const loadRealTeams = async () => {
		if (!REAL_PLAYERS_INFO) {
			throw new Error("No real teams");
		}
		const leagueInfo = await toWorker("main", "getLeagueInfo", {
			type: "real",
			season: REAL_PLAYERS_INFO.MAX_SEASON,
			phase: PHASE.PRESEASON,
			randomDebuts: false,
			randomDebutsKeepCurrent: false,
			realDraftRatings: "rookie",
			includePlayers: false,
			realStats: "none",
		});
		return {
			confs: unwrapGameAttribute(leagueInfo.gameAttributes, "confs"),
			divs: unwrapGameAttribute(leagueInfo.gameAttributes, "divs"),
			teams: applyRealTeamInfos(
				helpers.addPopRank(helpers.deepCopy(leagueInfo.teams)),
				props.realTeamInfo,
				leagueInfo.startingSeason,
			),
		};
	};

	const pickTeamSource = async (teamSource: TeamSource) => {
		let leagueTeams = teamSource === "real" ? realTeams : FAKE_TEAMS;
		if (!leagueTeams) {
			setLoadingRealTeams(true);
			try {
				leagueTeams = await loadRealTeams();
				setRealTeams(leagueTeams);
			} catch (error) {
				showNotification({
					type: "error",
					text: error.message,
					persistent: true,
				});
				return;
			} finally {
				setLoadingRealTeams(false);
			}
		}
		dispatch({ type: "setTeamSource", teamSource, leagueTeams });
	};

	// Start loading historical stats before the league is actually created, since it's a large file
	const prefetchRealPlayerStats =
		state.customize === "real" &&
		effectiveSettings.realStats !== "none" &&
		state.keptKeys.includes("players");
	useEffect(() => {
		if (prefetchRealPlayerStats) {
			void toWorker("main", "prefetchRealPlayerStats", undefined);
		}
	}, [prefetchRealPlayerStats]);

	let pageTitle = title;
	if (currentScreen === "teams") {
		pageTitle = "Customize Teams";
	} else if (currentScreen === "settings") {
		pageTitle = "Customize Settings";
	}

	useTitleBar({
		title: pageTitle,
		hideNewWindow: true,
	});

	let subPage = null;
	if (currentScreen === "teams") {
		subPage = (
			<m.div
				key="screen-teams"
				variants={animationVariants}
				initial="right"
				animate="visible"
				exit="right"
			>
				<CustomizeTeams
					onCancel={() => {
						setCurrentScreen("default");
					}}
					onSave={({ confs, divs, teams }) => {
						dispatch({
							type: "setTeams",
							confs: confs as NonEmptyArray<Conf>,
							divs: divs as NonEmptyArray<Div>,
							teams: helpers.addPopRank(teams),
						});
						setCurrentScreen("default");
					}}
					initialConfs={state.confs}
					initialDivs={state.divs}
					initialTeams={state.teams}
					getDefaultConfsDivsTeams={() => {
						return state.teamSource === "real" && realTeams
							? realTeams
							: FAKE_TEAMS;
					}}
					godModeLimits={props.godModeLimits}
					realTeamInfo={props.realTeamInfo}
				/>
			</m.div>
		);
	}

	const createLeagueText = importing ? "Import league" : "Create league";

	if (currentScreen === "settings") {
		subPage = (
			<m.div
				key="screen-settings"
				variants={animationVariants}
				initial="right"
				animate="visible"
				exit="right"
			>
				<CustomizeSettings
					onBack={(settings) => {
						dispatch({ type: "setSettings", settings });
						setCurrentScreen("default");
					}}
					onSave={async (settings) => {
						await createLeague(settings);
					}}
					initial={{
						...effectiveSettings,
						numActiveTeams: displayedTeams.length,
						difficulty: state.difficulty,
						confs: state.confs,
					}}
					saveText={createLeagueText}
					hasPlayers={state.keptKeys.includes("players")}
					// Don't want legends for this!
					realPlayers={state.customize === "real"}
					collegeLevel={collegeLeague}
				/>
			</m.div>
		);
	}

	const disableWhileLoadingLeagueFile =
		((state.customize === "custom-rosters" ||
			state.customize === "custom-url") &&
			((state.file === undefined && state.url === undefined) ||
				state.loadingLeagueFile)) ||
		((state.customize === "real" || state.customize === "legends") &&
			state.pendingInitialLeagueInfo) ||
		(state.customize === "crossEra" &&
			(state.loadingLeagueFile || state.pendingInitialLeagueInfo)) ||
		(teamSourceChoice && loadingRealTeams);
	const showLoadingIndicator =
		disableWhileLoadingLeagueFile &&
		(state.loadingLeagueFile ||
			loadingRealTeams ||
			((state.customize === "real" ||
				state.customize === "legends" ||
				state.customize === "crossEra") &&
				state.pendingInitialLeagueInfo));

	const bannedExpansionSeasons = [
		// Because of other mergers
		1947, 1948, 1949,

		// Because of ABA merger
		1976,
	];
	let invalidSeasonPhaseMessage: string | undefined;
	if (
		realPhase > PHASE.PLAYOFFS &&
		bannedExpansionSeasons.includes(state.season)
	) {
		invalidSeasonPhaseMessage =
			"Starting after the playoffs is not yet supported for seasons where league mergers occurred.";
	}
	if (
		REAL_PLAYERS_INFO &&
		state.season === REAL_PLAYERS_INFO.MAX_SEASON &&
		realPhase > REAL_PLAYERS_INFO.MAX_PHASE
	) {
		invalidSeasonPhaseMessage = `Sorry, I'm not allowed to share the results of the ${REAL_PLAYERS_INFO.MAX_SEASON} ${
			REAL_PLAYERS_INFO.MAX_PHASE === PHASE.PRESEASON
				? "season"
				: PHASE_TEXT[REAL_PLAYERS_INFO.MAX_PHASE]
		} yet.`;
	}

	const sortedDisplayedTeams = orderBy(displayedTeams, ["region", "name"]);

	return (
		<>
			<Activity mode={mainScreenHidden ? "hidden" : "visible"}>
				<m.form
					variants={animationVariants}
					initial={false}
					animate={onMainScreen ? "visible" : "left"}
					onAnimationStart={(definition) => {
						if (definition === "visible") {
							setMainScreenHiddenFor(undefined);
						}
					}}
					onAnimationComplete={(definition) => {
						if (definition === "left" && !onMainScreen) {
							setMainScreenHiddenFor(currentScreen);
						}
					}}
					onSubmit={async (event) => {
						event.preventDefault();
						await createLeague();
					}}
					style={{
						maxWidth: 800,

						// While another screen is open, take this out of the layout so that screen is not pushed down while they slide past each other
						...(onMainScreen
							? undefined
							: { position: "absolute", width: "100%" }),
					}}
				>
					{importing ? (
						<>
							<p>
								Here you can create a new league that overwrites one of your
								existing leagues. This is no different than deleting the
								existing league and creating a new one, it's just a little more
								convenient for people who do that a lot.
							</p>
							<p>
								If you just want to create a new league,{" "}
								<a href="/new_league">click here</a>.
							</p>
						</>
					) : null}
					<div className="row">
						<div className="col-sm-6">
							<div className="mb-3">
								<label className="form-label" htmlFor="new-league-name">
									League name
								</label>
								<input
									id="new-league-name"
									className="form-control"
									type="text"
									value={state.name}
									onChange={(event) => {
										dispatch({
											type: "setName",
											name: event.target.value,
										});
									}}
								/>
							</div>

							<div className="mb-3">
								<label className="form-label">Multiplayer</label>
								<div className="btn-group d-flex" role="group">
									{(
										[
											["none", "Single player"],
											["create", "Create room"],
											["join", "Join room"],
										] as const
									).map(([value, label]) => (
										<button
											key={value}
											type="button"
											className={`btn ${roomMode === value ? "btn-primary" : "btn-light"}`}
											onClick={() => {
												setRoomMode(value);
												if (value === "create" && roomCode.trim() === "") {
													setRoomCode(generateRoomCode());
												}
											}}
										>
											{label}
										</button>
									))}
								</div>

								{roomMode !== "none" ? (
									<div className="mt-2">
										<div className="input-group">
											<input
												id="new-league-room-code"
												className="form-control"
												type="text"
												placeholder={
													roomMode === "create"
														? "brisk-falcon-482"
														: "Code from your league-mate"
												}
												value={roomCode}
												onChange={(event) => {
													setRoomCode(event.target.value);
												}}
											/>
											{roomMode === "create" ? (
												<button
													type="button"
													className="btn btn-secondary"
													onClick={() => setRoomCode(generateRoomCode())}
												>
													Generate
												</button>
											) : null}
										</div>
										{roomMode === "create" &&
										roomCodeWarning(roomCode) !== undefined ? (
											<div className="form-text text-warning">
												{roomCodeWarning(roomCode)}
											</div>
										) : null}

										{roomMode === "create" ? null : (
											<div className="form-check mt-2">
												<input
													id="new-league-room-host"
													className="form-check-input"
													type="checkbox"
													checked={roomIsHost}
													onChange={(event) => {
														setRoomIsHost(event.target.checked);
													}}
												/>
												<label
													className="form-check-label"
													htmlFor="new-league-room-host"
												>
													Sim here
												</label>
											</div>
										)}
									</div>
								) : null}
							</div>

							{state.customize === "default" ||
							state.customize === "crossEra" ? (
								<div className="mb-3">
									<label
										className="form-label"
										htmlFor="new-league-starting-season"
									>
										Season
									</label>
									<input
										id="new-league-starting-season"
										className="form-control"
										type="text"
										value={startingSeason}
										onChange={(event) => {
											setStartingSeason(event.target.value);
										}}
										inputMode="numeric"
									/>
								</div>
							) : null}

							{state.customize === "real" ? (
								<>
									<div className="mb-3">
										<LeagueMenu
											value={String(state.season)}
											values={seasons}
											getLeagueInfo={async (value, value2) => {
												const leagueInfo = await toWorker(
													"main",
													"getLeagueInfo",
													{
														type: "real",
														season: Number.parseInt(value),
														phase: collegeLeague ? PHASE.PRESEASON : value2,
														randomDebuts:
															effectiveSettings.randomization === "debuts" ||
															effectiveSettings.randomization ===
																"debutsKeepCurrent" ||
															effectiveSettings.randomization ===
																"debutsForever" ||
															effectiveSettings.randomization ===
																"debutsForeverKeepCurrent",
														randomDebutsKeepCurrent:
															effectiveSettings.randomization ===
																"debutsKeepCurrent" ||
															effectiveSettings.randomization ===
																"debutsForeverKeepCurrent",
														realDraftRatings:
															effectiveSettings.realDraftRatings,
														includePlayers: false,

														// Adding historical seasons just screws up tid
														realStats: "none",
													},
												);

												return leagueInfo;
											}}
											onLoading={(value) => {
												const season = Number.parseInt(value);
												dispatch({ type: "setSeason", season });
											}}
											onDone={handleNewLeagueInfo}
											quickValues={[
												"1956",
												"1968",
												"1984",
												"1996",
												"2003",
												`${REAL_PLAYERS_INFO!.MAX_SEASON}`,
											]}
											value2={realPhase}
											values2={phases}
											onNewValue2={
												collegeLeague
													? undefined
													: (phase) => {
															dispatch({
																type: "setPhase",
																phase,
															});
														}
											}
										/>
										{invalidSeasonPhaseMessage ? (
											<div className="text-danger mt-1">
												{invalidSeasonPhaseMessage}
											</div>
										) : (
											<div className="text-body-secondary mt-1">
												{state.season} in BBGM is the {state.season - 1}-
												{String(state.season).slice(2)} season.
											</div>
										)}
									</div>
								</>
							) : null}

							{state.customize === "legends" ? (
								<div className="mb-3">
									<LeagueMenu
										value={state.legend}
										values={legends}
										getLeagueInfo={async (value) => {
											const leagueInfo = await toWorker(
												"main",
												"getLeagueInfo",
												{
													type: "legends",
													decade: value,
												},
											);

											return leagueInfo;
										}}
										onLoading={(legend) => {
											dispatch({ type: "setLegend", legend });
										}}
										onDone={(info) => {
											handleNewLeagueInfo({
												...info,
												randomization: "debuts",
											});
										}}
									/>
								</div>
							) : null}

							{college ? (
								<SchoolPicker
									allowNone={false}
									label="Pick your school"
									onChange={setSid}
									schools={schools}
									sid={sid}
								/>
							) : null}

							{teamSourceChoice ? (
								<div className="mb-3">
									<label className="form-label" id="new-league-team-source">
										{college ? "Pro teams" : "Teams"}
									</label>
									<div
										className="btn-group d-flex"
										role="group"
										aria-labelledby="new-league-team-source"
									>
										{(
											[
												["fake", "Fake"],
												["real", "Real"],
											] as const
										).map(([value, label]) => {
											const picked =
												value ===
												(loadingRealTeams ? "real" : state.teamSource);
											return (
												<button
													key={value}
													type="button"
													className={`btn ${picked ? "btn-primary" : "btn-light"}`}
													style={{ flexBasis: 0 }}
													aria-pressed={picked}
													disabled={loadingRealTeams}
													onClick={() => pickTeamSource(value)}
												>
													{label}
												</button>
											);
										})}
									</div>
								</div>
							) : null}

							<div className="mb-3">
								<label htmlFor="new-league-team" className="form-label me-2">
									{college ? "Pro team" : "Pick your team"}
								</label>
								{college ? null : (
									<NextPrevButtons
										currentItem={sortedDisplayedTeams.find(
											(t) => t.tid === state.tid,
										)}
										items={sortedDisplayedTeams}
										onChange={(newTeam) => {
											setProNone(false);
											dispatch({
												type: "setTid",
												tid: newTeam.tid,
											});
										}}
										disabled={disableWhileLoadingLeagueFile}
									/>
								)}
								<div className="input-group mb-1">
									<select
										id="new-league-team"
										className="form-select"
										disabled={disableWhileLoadingLeagueFile}
										value={noProTeam ? -1 : state.tid}
										onChange={(event) => {
											const tid = Number.parseInt(event.target.value);
											if (college) {
												setProTeam(tid >= 0);
												if (tid < 0) {
													return;
												}
											} else {
												setProNone(tid < 0);
												if (tid < 0) {
													return;
												}
											}
											dispatch({
												type: "setTid",
												tid,
											});
										}}
									>
										{collegeLeague ? <option value={-1}>None</option> : null}
										{sortedDisplayedTeams.map((t) => {
											return (
												<option key={t.tid} value={t.tid}>
													{showLoadingIndicator
														? "Loading..."
														: `${t.region} ${t.name}${
																t.season !== undefined ? ` (${t.season})` : ""
															}`}
												</option>
											);
										})}
									</select>
									{state.customize === "default" ||
									state.customize === "crossEra" ? (
										<button
											className="btn btn-light-bordered"
											disabled={disableWhileLoadingLeagueFile}
											type="button"
											onClick={() => {
												setCurrentScreen("teams");
											}}
										>
											Customize
										</button>
									) : null}
									<button
										className="btn btn-light-bordered"
										disabled={disableWhileLoadingLeagueFile}
										type="button"
										onClick={() => {
											const t = choice(displayedTeams);
											if (college) {
												setProTeam(true);
											}
											setProNone(false);
											dispatch({ type: "setTid", tid: t.tid });
										}}
									>
										Random
									</button>
								</div>
								{noProTeam ? null : !effectiveSettings.equalizeRegions ? (
									<PopText
										className="text-body-secondary"
										tid={state.tid}
										teams={displayedTeams}
										numActiveTeams={displayedTeams.length}
									/>
								) : (
									<span className="text-body-secondary">Population: equal</span>
								)}
								{state.customize === "crossEra" ? (
									<div className="d-flex mt-1">
										{showSeasonRange ? (
											<SelectSeasonRange
												className="me-auto"
												disabled={disableWhileLoadingLeagueFile}
												seasonRange={seasonRange}
												setters={[setSeasonCrossEraStart, setSeasonCrossEraEnd]}
											/>
										) : null}
										<ActionButton
											variant="secondary"
											type="button"
											disabled={disableWhileLoadingLeagueFile}
											processing={showLoadingIndicator}
											onClick={generateCrossEraTeams}
											processingText="Selecting teams"
										>
											Regenerate Historical Teams
										</ActionButton>
										{showSeasonRange ? null : (
											<button
												className="btn btn-secondary ms-auto"
												disabled={disableWhileLoadingLeagueFile}
												onClick={() => {
													setShowSeasonRange(true);
												}}
											>
												Set season range
											</button>
										)}
									</div>
								) : null}
							</div>

							{collegeChoice ? (
								<>
									<div className="form-check form-switch mb-3">
										<input
											className="form-check-input"
											type="checkbox"
											id="new-league-college"
											checked={collegeOn}
											onChange={(event) => {
												setCollegeOn(event.target.checked);
											}}
										/>
										<label
											className="form-check-label"
											htmlFor="new-league-college"
										>
											College
										</label>
									</div>
									{collegeOn ? (
										<SchoolPicker
											allowNone
											label="Your school"
											onChange={setProPageSid}
											schools={schools}
											sid={proPageSid}
										/>
									) : null}
								</>
							) : null}

							<div className={noProTeam ? "d-none" : "mb-3"}>
								<label className="form-label" htmlFor="new-league-difficulty">
									Difficulty
								</label>
								<select
									id="new-league-difficulty"
									className="form-select mb-1"
									onChange={(event) => {
										dispatch({
											type: "setDifficulty",
											difficulty: event.target.value,
										});
									}}
									value={state.difficulty}
								>
									{Object.entries(DIFFICULTY).map(([text, numeric]) => (
										<option key={numeric} value={numeric}>
											{text}
										</option>
									))}
									{!Object.values(DIFFICULTY).includes(state.difficulty) ? (
										<option value={state.difficulty}>
											Custom (from league file)
										</option>
									) : null}
								</select>
								<span className="text-body-secondary">
									{descriptions.difficulty}
								</span>
							</div>

							<div className="mt-3 d-flex flex-wrap justify-content-center gap-2">
								<ActionButton
									size="lg"
									type="submit"
									disabled={
										state.creating ||
										disableWhileLoadingLeagueFile ||
										!!invalidSeasonPhaseMessage
									}
									processing={state.creating}
								>
									{createLeagueText}
								</ActionButton>

								<button
									className="btn btn-lg btn-secondary"
									type="button"
									disabled={
										state.creating ||
										disableWhileLoadingLeagueFile ||
										!!invalidSeasonPhaseMessage
									}
									onClick={() => {
										setCurrentScreen("settings");
									}}
								>
									Customize settings
								</button>
							</div>

							{customizedSettingNames.length > 0 ? (
								<div className="text-center mt-3">
									<OverlayTrigger
										trigger="click"
										placement="auto"
										rootClose
										overlay={
											<Popover>
												<Popover.Body>
													<ul className="ps-3">
														{customizedSettingNames.map((name) => (
															<li key={name}>{name}</li>
														))}
													</ul>
													<button
														type="button"
														className="btn btn-danger"
														disabled={state.creating}
														onClick={() => {
															dispatch({ type: "resetCustomizedSettings" });
														}}
													>
														Reset all
													</button>
												</Popover.Body>
											</Popover>
										}
									>
										<button type="button" className="btn btn-link p-0 border-0">
											{customizedSettingNames.length} customized{" "}
											{helpers.plural("setting", customizedSettingNames.length)}
										</button>
									</OverlayTrigger>
								</div>
							) : null}

							{(state.file || state.url) &&
							(leagueCreationPercent?.id === leagueCreationID ||
								leagueCreation?.id === leagueCreationID) ? (
								<div className="mt-3">
									<ProgressBarText
										text={leagueCreation?.status ?? ""}
										percent={leagueCreationPercent?.percent ?? 0}
									/>
								</div>
							) : null}
						</div>

						{props.type === "custom" ||
						props.type === "real" ||
						props.type === "legends" ||
						props.type === "crossEra" ||
						(college && REAL_PLAYERS_INFO) ? (
							<div
								className={clsx(
									"col-sm-6 order-first order-sm-last mb-3 mb-sm-0",
									{
										"d-none d-sm-block": props.type === "real",
									},
								)}
							>
								<div className="card bg-light mt-1">
									{props.type === "real" ? (
										<>
											<ul className="list-group list-group-flush">
												<li className="list-group-item bg-light">
													<h3>
														Start in any season back to{" "}
														{REAL_PLAYERS_INFO!.MIN_SEASON}
													</h3>
													<p className="mb-0">
														Players, teams, rosters, and contracts are generated
														from real data. Draft classes are included up to
														today.
													</p>
												</li>
												<li className="list-group-item bg-light">
													<h3>Watch your league evolve over time</h3>
													<p className="mb-0">
														There were only 11 teams in{" "}
														{REAL_PLAYERS_INFO!.MIN_SEASON}, playing a very
														different brand of basketball than today. Live
														through expansion drafts, league rule changes, team
														relocations, economic growth, and changes in style
														of play.
													</p>
												</li>
												<li className="list-group-item bg-light">
													<h3>Every league is different</h3>
													<p className="mb-0">
														Draft prospects always start the same, but they have
														different career arcs in every league. See busts
														meet their potentials, see injury-shortened careers
														play out in full, and see new combinations of
														players lead to dynasties.
													</p>
												</li>
											</ul>
										</>
									) : null}
									{props.type === "legends" ? (
										<>
											<ul className="list-group list-group-flush">
												<li className="list-group-item bg-light">
													<h3>Legends mode</h3>
													<p>
														Each team is filled with the best players from that
														franchise's history. Create a league with players
														from only one decade, or the greatest players of all
														time.
													</p>
													<p>
														By default, "Random Debuts" is enabled, meaning that
														any real players not on the initial teams will be
														randomly placed in future draft classes.
													</p>
													<p className="mb-0">
														<a href="https://zengm.com/blog/2020/05/legends-leagues/">
															More details
														</a>
													</p>
												</li>
											</ul>
										</>
									) : null}
									{props.type === "crossEra" ? (
										<>
											<ul className="list-group list-group-flush">
												<li className="list-group-item bg-light">
													<h3>Mix historical teams in one league</h3>
													<p>
														Cross-era leagues are filled with real historical
														teams from different seasons. Each league you create
														has a new set of teams.
													</p>
													<h3>
														Pick a range of historical seasons to draw from
													</h3>
													<p>
														League structure (number of
														teams/divisions/conferences) is based on the upper
														end of the selected season range.
													</p>
													<h3>Real/random draft classes</h3>
													<p className="mb-0">
														By default, "Random Debuts" is enabled, meaning that
														any real players not on the initial teams will be
														randomly placed in future draft classes.
													</p>
												</li>
											</ul>
										</>
									) : null}
									{college ? (
										<div
											className="card-body"
											style={{ marginBottom: "-1rem" }}
										>
											<h2 className="card-title">Customize</h2>
											<div className="mb-3">
												<select
													className="form-select"
													onChange={(event) => {
														const newCustomize = event.target.value as any;
														dispatch({
															type: "setCustomize",
															customize: newCustomize,
														});
														if (newCustomize === "default") {
															dispatch({
																type: "clearLeagueFile",
																defaultSettings: props.defaultSettings,
															});
														}
													}}
													value={state.customize}
												>
													<option value="default">
														Random players and teams
													</option>
													<option value="real">Real players and teams</option>
													{REAL_PLAYERS_INFO?.legends ? (
														<option value="legends">Legends</option>
													) : null}
												</select>
											</div>
										</div>
									) : null}
									{props.type === "custom" ? (
										<div
											className="card-body"
											style={{ marginBottom: "-1rem" }}
										>
											<h2 className="card-title">Customize</h2>
											<div className="mb-3">
												<select
													className="form-select"
													onChange={(event) => {
														const newCustomize = event.target.value as any;
														dispatch({
															type: "setCustomize",
															customize: newCustomize,
														});
														if (
															newCustomize !== "real" &&
															newCustomize !== "legends"
														) {
															dispatch({
																type: "clearLeagueFile",
																defaultSettings: props.defaultSettings,
															});
														}
														if (newCustomize === "crossEra") {
															generateCrossEraTeams();
														}
													}}
													value={state.customize}
												>
													<option value="default">
														{REAL_PLAYERS_INFO
															? "Random players and teams"
															: "Default"}
													</option>
													{REAL_PLAYERS_INFO ? (
														<option value="real">Real players and teams</option>
													) : null}
													{REAL_PLAYERS_INFO ? (
														<option value="crossEra">Cross-era</option>
													) : null}
													{REAL_PLAYERS_INFO?.legends ? (
														<option value="legends">Legends</option>
													) : null}
													<option value="custom-rosters">
														Upload league file
													</option>
													<option value="custom-url">
														Enter league file URL
													</option>
												</select>
												{state.customize === "custom-rosters" ||
												state.customize === "custom-url" ? (
													<p className="mt-3">
														League files can contain teams, players, settings,
														and other data. You can create a league file by
														going to Tools &gt; Export within a league, or by{" "}
														<a
															href={`https://${WEBSITE_ROOT}/manual/customization/`}
														>
															creating a custom league file
														</a>
														.
													</p>
												) : null}
											</div>
											{state.customize === "custom-rosters" ||
											state.customize === "custom-url" ? (
												<div className="my-3">
													<LeagueFileUpload
														onLoading={() => {
															dispatch({ type: "loadingLeagueFile" });
														}}
														onDone={handleNewLeagueFile}
														enterURL={state.customize === "custom-url"}
														initialURL={state.initialURL}
													/>
												</div>
											) : null}

											<LeaguePartPicker
												allKeys={state.allKeys}
												keptKeys={state.keptKeys}
												setKeptKeys={(keptKeys) => {
													dispatch({ type: "setKeptKeys", keptKeys });
												}}
											/>
										</div>
									) : null}
								</div>
							</div>
						) : null}
					</div>
				</m.form>
			</Activity>
			<AnimatePresence mode="popLayout" initial={false}>
				{subPage}
			</AnimatePresence>
		</>
	);
};

export default NewLeague;
