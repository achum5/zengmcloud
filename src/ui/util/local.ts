import { createWithEqualityFn } from "zustand/traditional";
import { shallow } from "zustand/shallow";
import type { LocalStateUI, GameAttributesLeague } from "../../common/types.ts";
import { defaultGameAttributes } from "../../common/defaultGameAttributes.ts";
import { safeLocalStorage } from "./safeLocalStorage.ts";
import { gameAttributesSyncedToUi } from "../../common/gameAttributesSyncedToUi.ts";

// These are variables that are needed to display parts of the UI not driven explicitly by worker/views/*.js files. Like
// the top navbar, the multi team menu, etc. They come from gameAttributes, the account system, and elsewhere.

type LocalActions = {
	deleteGames: (gids: number[]) => void;
	mergeGames: (games: LocalStateUI["games"]) => void;
	resetLeague: () => void;
	setShowLeagueTopBar: (showLeagueTopBar: boolean) => void;
	setShowDepthChart: (showDepthChart: boolean) => void;
	setGamecastLayout: (gamecastLayout: boolean) => void;
	setNewInterface: (newInterface: boolean) => void;
	setRefreshedLook: (refreshedLook: boolean) => void;
	setSidebarOpen: (sidebarOpen: boolean) => void;
	update: (obj: Partial<LocalStateUI>) => void;
	updateGameAttributes: (
		gameAttributes: Partial<GameAttributesLeague>,
		flagOverrides?: LocalStateUI["flagOverrides"],
	) => void;
};

const defaultUnits: "metric" | "us" =
	window.navigator.language === "en-US" ? "us" : "metric";

const SHOW_DEPTH_CHART_KEY = "bbgmShowDepthChart";
const GAMECAST_LAYOUT_KEY = "bbgmGamecastLayout";
const NEW_INTERFACE_KEY = "bbgmNewInterface";
const REFRESHED_LOOK_KEY = "bbgmRefreshedLook";

type LocalStateWithActions = LocalStateUI & {
	actions: LocalActions;
};

let initialSidebarOpen: boolean;
if (window.innerWidth >= 1200) {
	// Large screen - default may be saved, if not default to open
	const saved = safeLocalStorage.getItem("sidebarOpen");
	initialSidebarOpen = saved !== "false";
} else {
	initialSidebarOpen = false;
}

let initialShowLeagueTopBar: boolean;
const showTemp = safeLocalStorage.getItem("bbgmShowLeagueTopBar");
if (showTemp === "true") {
	initialShowLeagueTopBar = true;
} else if (showTemp === "false") {
	initialShowLeagueTopBar = false;
} else {
	initialShowLeagueTopBar = true;
}

// On unless this device has said otherwise.
const initialShowDepthChart =
	safeLocalStorage.getItem(SHOW_DEPTH_CHART_KEY) !== "false";

// The live game's tabbed layout (see LiveGame/gamecast): off unless this
// device has turned it on, while it's new.
const initialGamecastLayout =
	safeLocalStorage.getItem(GAMECAST_LAYOUT_KEY) === "true";

// The new interface (League Hub shell): off unless this device has turned it
// on, while it's being built.
const initialNewInterface =
	safeLocalStorage.getItem(NEW_INTERFACE_KEY) === "true";

// The refreshed look (team banners, the one-page box score): off unless this
// device has turned it on.
const initialRefreshedLook =
	safeLocalStorage.getItem(REFRESHED_LOOK_KEY) === "true";

const useLocalRaw = createWithEqualityFn<LocalStateWithActions>(
	(set, get) => ({
		alwaysShowCountry: false,
		budget: defaultGameAttributes.budget,
		challengeNoRatings: false,
		hideRatingsOnesDigit: false,
		hideRatingsOnesDigitExceptProspects: false,
		hideTeamRatings: false,
		teamRatingsDelaySeasons: 0,
		challengeNoTrades: false,
		tradesAfterDeadline: false,
		currencyFormat: defaultGameAttributes.currencyFormat,
		customMenu: undefined,
		draftType: defaultGameAttributes.draftType,
		email: undefined,
		fantasyPoints: undefined,
		flagOverrides: {},
		fullNames: false,
		tradingCards: true,
		tickerItems: [],
		leagueTickerVisible: false,
		gameOver: false,
		calendarDate: undefined,
		calendarOpeningNight: undefined,
		gameSimInProgress: false,
		games: [],
		gender: defaultGameAttributes.gender,
		gold: undefined,
		godMode: false,
		college: false,
		collegePolls: undefined,
		socialFeed: false,
		leagueLogo: "",
		newInterface: initialNewInterface,
		refreshedLook: initialRefreshedLook,
		hideDisabledTeams: false,
		homeCourtAdvantage: 1,
		keyboardShortcuts: undefined,
		lid: undefined,
		liveGameInProgress: false,
		ownLiveSim: false,
		mpSyncActive: false,
		mpSyncIsHost: false,
		mpSyncHostName: undefined,
		mpSyncReady: false,
		mpSyncReconnecting: false,
		mpAutoPlay: undefined,
		mpSyncUpload: undefined,
		mpSyncUploadOk: 0,
		mpPendingUploads: 0,
		mpSyncHealthy: false,
		mpEditsPaused: false,
		mpCatchUp: undefined,
		searchProgress: undefined,
		mpLiveBroadcast: undefined,
		mpLiveWatchable: undefined,
		mpLiveOffer: undefined,
		mpLiveGames: [],
		mpLiveChat: [],
		mpPhaseReady: undefined,
		mpLotteryReveal: undefined,
		luxuryPayroll: defaultGameAttributes.luxuryPayroll,
		luxuryTax: defaultGameAttributes.luxuryTax,
		maxContract: defaultGameAttributes.maxContract,
		minContract: defaultGameAttributes.minContract,
		minPayroll: defaultGameAttributes.minPayroll,
		nbaCalendar: defaultGameAttributes.nbaCalendar,
		neutralSite: defaultGameAttributes.neutralSite,
		nextPhase: undefined,
		numGames: defaultGameAttributes.numGames[0].value,
		numPeriods: defaultGameAttributes.numPeriods,
		numWatchColors: defaultGameAttributes.numWatchColors,
		otherTeamsWantToHire: false,
		phase: 0,
		phaseText: "",
		playMenuOptions: [],
		popup: window.location.search === "?w=popup",
		recapAIProvider: "claude",
		quarterLength: defaultGameAttributes.quarterLength,
		realisticFrontOffices: false,
		contractRules: false,
		salaryCap: defaultGameAttributes.salaryCap,
		salaryCapType: defaultGameAttributes.salaryCapType,
		hardCapAmount: defaultGameAttributes.hardCapAmount,
		hardCapTids: defaultGameAttributes.hardCapTids,
		hardCapUseLuxuryTax: defaultGameAttributes.hardCapUseLuxuryTax,
		season: 0,
		showLeagueTopBar: initialShowLeagueTopBar,
		showDepthChart: initialShowDepthChart,
		gamecastLayout: initialGamecastLayout,
		showNagModal: false,
		sidebarOpen: initialSidebarOpen,
		spectator: false,
		startingSeason: 0,
		statusText: "Idle",
		teamInfoCache: [],
		units: defaultUnits,
		userTid: 0,
		userTids: [],
		username: undefined,
		workerBusy: false,
		title: undefined,
		titleBarHidden: 0,
		hideNewWindow: false,
		jumpTo: false,
		jumpToSeason: undefined,
		dropdown: undefined,
		moreInfoSeason: undefined,
		moreInfoTid: undefined,
		stickyFooterAd: false,
		stickyFormButtons: false,

		actions: {
			deleteGames(gids: number[]) {
				set((state) => {
					const newGames = state.games.filter(
						(game) => !gids.includes(game.gid),
					);

					return {
						games: newGames,
					};
				});
			},

			mergeGames(games: LocalStateUI["games"]) {
				set((state) => {
					// Planned playoff games come fresh with every merge (see
					// getUpcomingGamesForUI), so last time's go.
					const newGames = state.games.filter((game) => !game.planned);

					for (const game of games) {
						const index = newGames.findIndex(
							(newGame) => newGame.gid === game.gid,
						);
						if (index >= 0) {
							newGames[index] = game;
						} else {
							newGames.push(game);
						}
					}

					return {
						games: newGames,
					};
				});
			},

			// Reset any values specific to a league. statusText and phaseText will be set later, no need to override here and cause UI flicker
			resetLeague() {
				set({
					alwaysShowCountry: false,
					challengeNoRatings: false,
					hideRatingsOnesDigit: false,
					hideRatingsOnesDigitExceptProspects: false,
					hideTeamRatings: false,
					teamRatingsDelaySeasons: 0,
					tradesAfterDeadline: false,
					games: [],
					tickerItems: [],
					leagueTickerVisible: false,
					godMode: false,
					college: false,
					collegePolls: undefined,
					socialFeed: false,
					leagueLogo: "",
					hideDisabledTeams: false,
					homeCourtAdvantage: 1,

					// Controller.tsx relies on this being undefined (or at least different than the new lid) to trigger calling beforeView.league
					calendarDate: undefined,
					calendarOpeningNight: undefined,
					lid: undefined,
					liveGameInProgress: false,
					nbaCalendar: defaultGameAttributes.nbaCalendar,
					ownLiveSim: false,
					mpSyncActive: false,
					mpSyncIsHost: false,
					mpSyncHostName: undefined,
					mpSyncReady: false,
					mpSyncReconnecting: false,
					mpAutoPlay: undefined,
					mpSyncUpload: undefined,
					mpSyncUploadOk: 0,
					mpPendingUploads: 0,
					mpSyncHealthy: false,
					mpEditsPaused: false,
					mpCatchUp: undefined,
					searchProgress: undefined,
					mpLiveBroadcast: undefined,
					mpLiveWatchable: undefined,
					mpLiveOffer: undefined,
					mpLiveGames: [],
					mpLiveChat: [],
					mpPhaseReady: undefined,
					mpLotteryReveal: undefined,
					numPeriods: defaultGameAttributes.numPeriods,
					nextPhase: undefined,
					numWatchColors: defaultGameAttributes.numWatchColors,
					otherTeamsWantToHire: false,
					phase: 0,
					playMenuOptions: [],
					quarterLength: defaultGameAttributes.quarterLength,
					realisticFrontOffices: false,
					contractRules: false,
					season: 0,
					startingSeason: 0,
					teamInfoCache: [],
					userTid: 0,
					userTids: [],
				});
			},

			setShowLeagueTopBar(showLeagueTopBar: boolean) {
				set({ showLeagueTopBar });
				safeLocalStorage.setItem(
					"bbgmShowLeagueTopBar",
					String(showLeagueTopBar),
				);
			},

			setShowDepthChart(showDepthChart: boolean) {
				set({ showDepthChart });
				safeLocalStorage.setItem(SHOW_DEPTH_CHART_KEY, String(showDepthChart));
			},

			setGamecastLayout(gamecastLayout: boolean) {
				set({ gamecastLayout });
				safeLocalStorage.setItem(GAMECAST_LAYOUT_KEY, String(gamecastLayout));
			},

			setNewInterface(newInterface: boolean) {
				set({ newInterface });
				safeLocalStorage.setItem(NEW_INTERFACE_KEY, String(newInterface));
			},

			setRefreshedLook(refreshedLook: boolean) {
				set({ refreshedLook });
				safeLocalStorage.setItem(REFRESHED_LOOK_KEY, String(refreshedLook));
			},

			setSidebarOpen(sidebarOpen: boolean) {
				if (window.innerWidth >= 1200) {
					if (sidebarOpen) {
						// Don't save true, cause default is true
						safeLocalStorage.removeItem("sidebarOpen");
					} else {
						safeLocalStorage.setItem("sidebarOpen", "false");
					}
				}

				set({ sidebarOpen });
			},

			update(obj: Partial<LocalStateUI>) {
				if (Object.hasOwn(obj, "units") && obj.units === undefined) {
					obj.units = defaultUnits;
				}

				const email = obj.email;
				// Freestar hashed-email passthrough is ad targeting; with ads disabled
				// window.freestar never loads, so guard against it to avoid throwing.
				if (email && !obj.gold && window.freestar) {
					window.freestar.queue.push(async () => {
						// https://freestarhelp.zendesk.com/hc/en-us/articles/34498258990868-Hashed-Email-Passthrough
						const freestarNormalizeEmail = (email: string) => {
							const EMAIL_REGEX = /^[^\s@]+@[^\s@]+$/;
							if (!EMAIL_REGEX.test(email)) {
								return;
							}

							email = email.trim().toLowerCase();

							const parts = email.split("@");
							let username = parts[0];
							const domain = parts[1];

							if (username !== undefined && domain === "gmail.com") {
								// Remove + and everything after
								const plusIndex = username.indexOf("+");
								if (plusIndex !== -1) {
									username = username.slice(0, plusIndex);
								}

								// Remove periods
								username = username.replace(/\./g, "");

								return `${username}@${domain}`;
							}

							return email;
						};

						const normalizedEmail = freestarNormalizeEmail(email);
						if (normalizedEmail !== undefined) {
							async function hash(
								algorithm: AlgorithmIdentifier,
								data: BufferSource,
							) {
								const buffer = await crypto.subtle.digest(algorithm, data);
								const bytes = new Uint8Array(buffer);

								// Chrome 140, Firefox 133, Safari 18.2 - switch to `bytes.toHex()`
								return [...bytes]
									.map((b) => b.toString(16).padStart(2, "0"))
									.join("");
							}

							const encoder = new TextEncoder();
							const data = encoder.encode(normalizedEmail);
							const sha1 = await hash("SHA-1", data);
							const sha256 = await hash("SHA-256", data);
							window.freestar?.identity?.setIdentity?.({
								hashes: {
									sha1,
									sha256,
								},
							});
						}
					});
				}

				set(obj);
			},

			updateGameAttributes(
				gameAttributes: Partial<GameAttributesLeague>,
				flagOverrides?: LocalStateUI["flagOverrides"],
			) {
				let update = false;

				const updates: Partial<LocalStateUI> = {};

				const state = get();
				for (const key of gameAttributesSyncedToUi) {
					if (
						Object.hasOwn(gameAttributes, key) &&
						state[key] !== gameAttributes[key]
					) {
						// @ts-expect-error
						updates[key] = gameAttributes[key];
						update = true;
					}
				}

				if (flagOverrides) {
					updates.flagOverrides = flagOverrides;
					update = true;
				}

				if (update) {
					set((state) => ({ ...state, ...updates }));
				}
			},
		},
	}),
	shallow,
);

const useLocal = <Key extends keyof LocalStateUI>(keys: Key[]) => {
	const selector = (state: LocalStateUI) => {
		const obj = {} as Pick<LocalStateUI, Key>;
		for (const key of keys) {
			obj[key] = state[key];
		}
		return obj;
	};

	return useLocalRaw(selector);
};

const local = useLocalRaw;

// This assumes the actions object never changes!
const localActions = local.getState().actions;

export { local, localActions, useLocal };
